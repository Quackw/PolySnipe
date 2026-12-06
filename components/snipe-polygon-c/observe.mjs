import {
  EXCHANGE,
  CTF_EXCHANGES,
  ORDER_FILLED,
  decodeHeader,
  hexQuantity,
  isHash,
  quantity,
  receiptActions,
  walletTopic
} from './fills.mjs';
import { RpcFailure } from './rpc.mjs';

const methodForBlock = (number) => [
  'eth_getBlockByNumber',
  [number === 'latest' ? number : hexQuantity(number), false]
];
const recentHeader = async (rpc, number) => {
  const [method, params] = methodForBlock(number);
  const answer = await rpc.call(method, params);
  return verifiedHeader(answer, number === 'latest' ? undefined : number);
};

function verifiedHeader(answer, number) {
  try {
    return decodeHeader(answer, number);
  } catch {
    throw new RpcFailure('C_RPC_HEADER_INVALID');
  }
}

async function readLogs(rpc, from, to, address, wallets, getRange) {
  try {
    const logs = await rpc.call('eth_getLogs', [
      {
        fromBlock: hexQuantity(from),
        toBlock: hexQuantity(to),
        address,
        topics: [ORDER_FILLED, null, wallets.map(walletTopic)]
      }
    ]);
    if (!Array.isArray(logs) || logs.length > 20000) throw new RpcFailure('C_RPC_LOG_RANGE_LIMIT', true);
    return logs;
  } catch (error) {
    if (!error.rangeLimit || from === to) throw error;
    getRange();
    const middle = Math.floor((from + to) / 2);
    return [
      ...(await readLogs(rpc, from, middle, address, wallets, getRange)),
      ...(await readLogs(rpc, middle + 1, to, address, wallets, getRange))
    ];
  }
}

export async function readActivation(rpc) {
  const first = await rpc.run((peer) => recentHeader(peer, 'latest'), { ordinal: 0, force: true });
  const second = await rpc.run((peer) => recentHeader(peer, 'latest'), { ordinal: 1, force: true });
  const start = Math.min(first.number, second.number);
  if (Math.abs(first.number - second.number) > 8) throw Error('C_ACTIVATION_PROVIDER_LAG');
  const [a, b] = await Promise.all(
    [0, 1].map((ordinal) => rpc.run((peer) => recentHeader(peer, start), { ordinal, force: true }))
  );
  if (a.hash !== b.hash) throw Error('C_ACTIVATION_PROVIDER_DISAGREEMENT');
  // Use the higher observed head so that no block already seen before activation
  // can become a delivery. A lagging RPC must catch up before activation passes.
  const latest = Math.max(first.number, second.number);
  const [x, y] =
    latest === start
      ? [a, b]
      : await Promise.all(
          [0, 1].map((ordinal) => rpc.run((peer) => recentHeader(peer, latest), { ordinal, force: true }))
        );
  if (x.hash !== y.hash) throw Error('C_ACTIVATION_PROVIDER_DISAGREEMENT');
  return x;
}

export function createObserver({
  config,
  store,
  rpc,
  scopeBridge,
  submit,
  report = () => {},
  wall = Date.now
}) {
  const initialWallets = new Set(config.wallets);
  const ctfControls = config.mode === 'shadow' && config.ctfControls;
  const addresses = ctfControls ? [EXCHANGE, ...CTF_EXCHANGES] : [EXCHANGE];
  async function plan(transport, wallets) {
    const head = await recentHeader(transport, 'latest');
    const old = store.cursor();
    if (head.number < old.number) throw new RpcFailure('C_RPC_HEAD_BEHIND_CHECKPOINT');
    let ancestor = old;
    if ((await recentHeader(transport, old.number)).hash !== old.hash) {
      ancestor = null;
      const history = store.ancestors().slice(1);
      for (let offset = 0; !ancestor && offset < history.length; offset += 12) {
        const slice = history.slice(offset, offset + 12);
        const canonical = await transport.batch(slice.map((block) => methodForBlock(block.number)));
        ancestor =
          slice.find((possible, i) => verifiedHeader(canonical[i], possible.number).hash === possible.hash) ??
          null;
      }
      if (!ancestor) throw Error('C_REORG_OUTSIDE_CHECKPOINT_HISTORY');
    }
    const remaining = Math.max(0, head.number - config.confirmations - ancestor.number);
    const count = Math.min(config.window, remaining);
    const from = ancestor.number + 1;
    const to = ancestor.number + count;
    const frames = [];
    const notes = [];
    let rangesSplit = 0;
    if (count) {
      const numbers = Array.from({ length: count }, (_, i) => from + i);
      const blocks = (await transport.batch(numbers.map(methodForBlock))).map((x, i) =>
        verifiedHeader(x, numbers[i])
      );
      let parent = ancestor;
      for (const row of blocks) {
        if (row.parentHash !== parent.hash) throw new RpcFailure('C_RPC_PARENT_CHAIN_CHANGED');
        parent = row;
        frames.push({ header: row, receivedAt: null, actions: [] });
      }
      // The old checkpoint schema recorded only the action hash. Consult the
      // original filter to identify an unresolved legacy attempt in this range.
      const scanWallets =
        scopeBridge && store.hasLegacyPending(from, to) ? new Set([...wallets, ...initialWallets]) : wallets;
      const raw = scanWallets.size
        ? await readLogs(
            transport,
            from,
            to,
            ctfControls ? addresses : EXCHANGE,
            [...scanWallets],
            () => rangesSplit++
          )
        : [];
      const logReadAt = wall();
      const byHash = new Map();
      for (const event of raw) {
        let number;
        try {
          number = quantity(event?.blockNumber);
        } catch {
          throw new RpcFailure('C_RPC_LOG_BLOCK_INVALID');
        }
        const frame = frames[number - from];
        if (
          event.removed === true ||
          !frame ||
          frame.header.hash !== event.blockHash ||
          !addresses.includes(event.address) ||
          !isHash(event.transactionHash) ||
          event.topics?.[0] !== ORDER_FILLED ||
          !scanWallets.has('0x' + String(event.topics[2] ?? '').slice(-40))
        )
          throw new RpcFailure('C_RPC_LOG_FORK_OR_SCOPE_MISMATCH');
        const id = event.address + ':' + event.transactionHash;
        const group = byHash.get(id) ?? {
          frame,
          hints: [],
          exchange: event.address,
          hash: event.transactionHash
        };
        if (group.frame !== frame) throw new RpcFailure('C_RPC_TX_BLOCK_CONFLICT');
        group.hints.push(event);
        byHash.set(id, group);
        frame.receivedAt = logReadAt;
      }
      // Bound RPC fan-out while retaining the complete receipts as a proof of
      // maker/taker attribution; never advance an incomplete checkpoint.
      const groups = [...byHash.values()];
      for (let offset = 0; offset < groups.length; offset += 8) {
        const slice = groups.slice(offset, offset + 8);
        const receipts = await transport.batch(
          slice.map(({ hash }) => ['eth_getTransactionReceipt', [hash]])
        );
        for (const [i, { hash, frame, hints, exchange }] of slice.entries()) {
          try {
            frame.actions.push(
              ...receiptActions({
                receipt: receipts[i],
                hash,
                header: frame.header,
                logHints: hints,
                wallets: scanWallets,
                exchange,
                onReject: (reason) => notes.push(reason)
              }).map((action) => ({ ...action, protocol: exchange === EXCHANGE ? 'PROTOCOL_V2' : 'CTF_V2' }))
            );
          } catch {
            throw new RpcFailure('C_RPC_RECEIPT_INCOMPLETE');
          }
        }
      }
      if ((await recentHeader(transport, to)).hash !== frames.at(-1).header.hash)
        throw new RpcFailure('C_RPC_PARENT_CHAIN_CHANGED');
    }
    return { head, ancestor, frames, remaining, notes, rangesSplit };
  }

  async function verifyForAdmission(header) {
    await rpc.run(async (transport) => {
      const [candidate, tip] = await transport.batch([
        methodForBlock(header.number),
        methodForBlock('latest')
      ]);
      if (
        verifiedHeader(candidate, header.number).hash !== header.hash ||
        verifiedHeader(tip).number - header.number < config.confirmations
      )
        throw new RpcFailure('C_RPC_BLOCK_NO_LONGER_CONFIRMED');
    });
  }

  async function advance() {
    const snapshot = await scopeBridge?.waitForScope();
    const wallets = snapshot?.wallets ?? initialWallets;
    function requireCurrentScope() {
      if (snapshot && scopeBridge.currentScope() !== snapshot) throw Error('C_BRIDGE_SCOPE_CHANGED');
    }
    const { head, ancestor, frames, remaining, notes, rangesSplit } = await rpc.run((transport) =>
      plan(transport, wallets)
    );
    // A stale RPC filter may have missed a newly added wallet. Retry from the
    // persisted cursor before committing any block scanned under that filter.
    requireCurrentScope();
    const cursor = store.cursor();
    store.maximum('max_head_lag_blocks', head.number - cursor.number);
    if (remaining > config.lagBlocks) store.metric('lag_alerts');
    if (rangesSplit) store.metric('rpc_subranges', rangesSplit);
    report({ kind: 'head', head: head.number, pending: remaining, lag_alert: remaining > config.lagBlocks });
    function reportFork(displaced) {
      for (const row of displaced)
        report({
          kind: 'orphan',
          key: row.action.replace(/^ctf:/, ''),
          block_hash: row.hash,
          outcome: row.outcome
        });
    }
    if (ancestor.number !== cursor.number) reportFork(store.rewind(ancestor));
    for (const note of notes) store.metric(note);
    for (const frame of frames) {
      const { header, receivedAt, actions } = frame;
      reportFork(store.discardForkAttempts(header));
      for (const { key, envelope, protocol } of actions) {
        const control = protocol === 'CTF_V2';
        const attemptKey = control ? 'ctf:' + key : key;
        const previous = store.disposition(header, attemptKey);
        if (previous && previous !== 'UNCONFIRMED_ACK') continue;
        const wallet = envelope.payload.proxyWallet;
        if (!wallets.has(wallet)) {
          if (previous === 'UNCONFIRMED_ACK')
            store.saveOutcome(header, attemptKey, 'ACK_UNCERTAIN_SCOPE_REMOVED');
          continue;
        }
        await verifyForAdmission(header);
        requireCurrentScope();
        const decisionAt = wall();
        store.intent(header, attemptKey, wallet);
        const outcome = control ? 'CONTROL_ONLY' : await submit(envelope, key);
        store.saveOutcome(header, attemptKey, outcome);
        report({
          kind: 'action',
          key,
          protocol,
          block: header.number,
          block_hash: header.hash,
          source_ms: header.timestamp * 1000,
          log_seen_ms: receivedAt,
          decision_ms: decisionAt,
          ack_ms: wall(),
          outcome
        });
      }
      requireCurrentScope();
      store.saveBlock(header, snapshot ? wallets : null);
    }
    return { head: head.number, processed: store.cursor().number, more: remaining > frames.length };
  }
  return { advance };
}
