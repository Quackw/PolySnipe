const MAX_BODY = 8 * 1024 * 1024;
const CALL_MS = 6000;

export class RpcFailure extends Error {
  constructor(code, rangeLimit = false) {
    super(code);
    this.rangeLimit = rangeLimit;
  }
}

function endpoint(value, scheme) {
  let url;
  try {
    url = new URL(value);
  } catch {
    throw Error('C_RPC_URL_INVALID');
  }
  if (url.protocol !== scheme || url.hash || !url.hostname || url.username || url.password)
    throw Error('C_RPC_URL_INVALID');
  return url;
}

async function readResponse(response) {
  const reader = response.body?.getReader();
  if (!reader) throw new RpcFailure('C_RPC_EMPTY_RESPONSE');
  const chunks = [];
  let size = 0;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > MAX_BODY) throw new RpcFailure('C_RPC_RESPONSE_LIMIT', true);
      chunks.push(Buffer.from(value));
    }
    return JSON.parse(Buffer.concat(chunks).toString());
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export function createPolygonRpc(
  providers,
  { fetchImpl = fetch, Socket = WebSocket, onMetric = () => {}, monotonic = () => performance.now() } = {}
) {
  if (!Array.isArray(providers) || providers.length !== 2) throw Error('C_TWO_RPC_PROVIDERS_REQUIRED');
  const peers = providers.map(({ http, ws }) => ({
    http: endpoint(http, 'https:'),
    ws: endpoint(ws, 'wss:'),
    verifiedAt: -Infinity,
    failures: 0,
    retryAt: 0
  }));
  if (peers[0].http.hostname === peers[1].http.hostname || peers[0].ws.hostname === peers[1].ws.hostname)
    throw Error('C_INDEPENDENT_RPC_PROVIDERS_REQUIRED');
  let nextId = 0;
  let active = 0;
  let watcher = null;
  let wake = null;
  let retryWsAt = 0;
  let wsFailures = 0;
  const controllers = new Set();
  let stopped = false;

  async function request(peer, methods) {
    if (stopped) throw new RpcFailure('C_RPC_CLOSED');
    const single = methods.length === 1;
    const calls = methods.map(([method, params]) => ({ jsonrpc: '2.0', id: ++nextId, method, params }));
    const abort = new AbortController();
    controllers.add(abort);
    try {
      const response = await fetchImpl(peer.http, {
        method: 'POST',
        redirect: 'error',
        signal: AbortSignal.any([abort.signal, AbortSignal.timeout(CALL_MS)]),
        headers: { 'content-type': 'application/json', accept: 'application/json' },
        body: JSON.stringify(single ? calls[0] : calls)
      });
      if (!response.ok) {
        await response.body?.cancel().catch(() => {});
        throw new RpcFailure(
          response.status === 429 ? 'C_RPC_429' : 'C_RPC_HTTP_FAILURE',
          response.status === 413
        );
      }
      const result = await readResponse(response);
      const values = single ? [result] : result;
      if (!Array.isArray(values) || values.length !== calls.length)
        throw new RpcFailure('C_RPC_BATCH_INCOMPLETE');
      const byId = new Map(values.map((row) => [row?.id, row]));
      return calls.map(({ id }) => {
        const row = byId.get(id);
        if (row?.jsonrpc !== '2.0') throw new RpcFailure('C_RPC_RESPONSE_INVALID');
        if (row.error)
          throw new RpcFailure('C_RPC_RESPONSE_ERROR', [-32005, -32602].includes(row.error.code));
        if (!Object.hasOwn(row, 'result')) throw new RpcFailure('C_RPC_EMPTY_RESPONSE');
        return row.result;
      });
    } catch (error) {
      if (error instanceof RpcFailure) throw error;
      throw new RpcFailure('C_RPC_TRANSPORT_FAILURE');
    } finally {
      controllers.delete(abort);
    }
  }

  function closeWatcher() {
    const previous = watcher;
    watcher = null;
    if (previous) {
      clearTimeout(previous.timer);
      try {
        previous.socket.close();
      } catch {}
    }
  }

  function maintainWatcher() {
    if (!wake || stopped || watcher || monotonic() < retryWsAt) return;
    let socket;
    function failed() {
      if (socket && watcher?.socket !== socket) return;
      closeWatcher();
      retryWsAt = monotonic() + Math.min(30000, 1000 * 2 ** Math.min(wsFailures++, 5));
      onMetric('head_subscription_failure');
    }
    try {
      socket = new Socket(peers[active].ws);
      let subscription;
      const timer = setTimeout(failed, CALL_MS);
      timer.unref?.();
      watcher = { socket, timer };
      socket.addEventListener('open', () => {
        try {
          socket.send(
            JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'eth_subscribe', params: ['newHeads'] })
          );
        } catch {
          failed();
        }
      });
      socket.addEventListener('message', (event) => {
        if (watcher?.socket !== socket) return;
        try {
          if (typeof event.data !== 'string' || Buffer.byteLength(event.data) > 16384) throw Error();
          const value = JSON.parse(event.data);
          if (!subscription && value.id === 1 && typeof value.result === 'string') {
            subscription = value.result;
            wsFailures = 0;
            clearTimeout(timer);
          } else if (
            subscription &&
            value.method === 'eth_subscription' &&
            value.params?.subscription === subscription &&
            value.params.result?.number
          ) {
            onMetric('head_notification');
            wake();
          } else if (!subscription) failed();
        } catch {
          failed();
        }
      });
      socket.addEventListener('error', failed, { once: true });
      socket.addEventListener('close', failed, { once: true });
    } catch {
      failed();
    }
  }

  async function run(work, { force = false, ordinal } = {}) {
    const order = ordinal === undefined ? [active, 1 - active] : [ordinal];
    let problem = new RpcFailure('C_RPC_BACKOFF');
    for (const n of order) {
      const peer = peers[n];
      if (!force && peer.retryAt > monotonic()) continue;
      try {
        if (monotonic() - peer.verifiedAt > 60000) {
          const [chainId] = await request(peer, [['eth_chainId', []]]);
          if (chainId !== '0x89') throw new RpcFailure('C_RPC_WRONG_CHAIN');
          peer.verifiedAt = monotonic();
        }
        const transport = {
          call: async (method, params) => (await request(peer, [[method, params]]))[0],
          batch: (methods) => request(peer, methods)
        };
        const result = await work(transport);
        peer.failures = 0;
        peer.retryAt = 0;
        if (ordinal === undefined && active !== n) {
          active = n;
          closeWatcher();
          wsFailures = 0;
          retryWsAt = 0;
          onMetric('rpc_failover');
        }
        return result;
      } catch (error) {
        if (!(error instanceof RpcFailure)) throw error;
        onMetric('rpc_failure');
        peer.failures += 1;
        peer.retryAt = monotonic() + Math.min(30000, 1000 * 2 ** Math.min(peer.failures - 1, 5));
        if (error.message === 'C_RPC_429') peer.retryAt = Math.max(peer.retryAt, monotonic() + 30000);
        problem = error;
      }
    }
    throw problem;
  }
  return {
    run,
    watch(onHead) {
      wake = onHead;
      maintainWatcher();
    },
    maintainWatcher,
    close() {
      stopped = true;
      wake = null;
      closeWatcher();
      for (const controller of controllers) controller.abort();
    }
  };
}
