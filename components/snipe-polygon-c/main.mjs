import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { privateDirectory, readPrivateFile, writePrivateFile } from '../snipe-v3-combined/private-files.mjs';
import { readActivationFile, validateActivation } from './config.mjs';
import { openCheckpoint } from './checkpoint.mjs';
import { connectPolygonBridge } from './bridge.mjs';
import { createPolygonRpc } from './rpc.mjs';
import { createObserver, readActivation } from './observe.mjs';
import { openShadow, openShadowJournal } from './shadow.mjs';

const MIN_SHADOW_MS = 12 * 60 * 60 * 1000;
const SHADOW_TAIL_MS = 35000;
const errorCode = (error) =>
  /^C_[A-Z0-9_]{2,72}$/.test(error?.message ?? '') ? error.message : 'C_RUNTIME_ERROR';

async function main() {
  process.umask(0o077);
  const directory = process.env.POLYSNIPE_C_STATE_DIR ?? '';
  const mode = process.env.POLYSNIPE_C_MODE;
  const command = process.argv[2];
  if (
    process.env.POLYSNIPE_C_ENABLE !== '1' ||
    !['shadow', 'live'].includes(mode) ||
    !['activate', 'run'].includes(command) ||
    process.argv.length !== 3
  )
    throw Error('C_OPERATOR_ENABLE_REQUIRED');
  if (!path.isAbsolute(directory)) throw Error('C_PRIVATE_STATE_PATH_REQUIRED');
  privateDirectory(directory);
  const duration = Number(process.env.POLYSNIPE_C_SHADOW_DURATION_MS ?? MIN_SHADOW_MS);
  if (
    mode === 'shadow' &&
    (!Number.isSafeInteger(duration) || duration < MIN_SHADOW_MS || duration > 2 * MIN_SHADOW_MS)
  )
    throw Error('C_SHADOW_DURATION_INVALID');
  const providers = ['PRIMARY', 'SECONDARY'].map((name) => ({
    http: process.env['POLYSNIPE_C_RPC_' + name + '_HTTPS'],
    ws: process.env['POLYSNIPE_C_RPC_' + name + '_WSS']
  }));
  let store;
  const rpc = createPolygonRpc(providers, { onMetric: (kind) => store?.metric(kind) });
  try {
    if (command === 'activate') {
      const local = JSON.parse(readPrivateFile(path.join(directory, 'scope.json'), 32768));
      const head = await readActivation(rpc);
      const config = validateActivation({
        version: 1,
        mode,
        run_id: 'polygon-c-' + randomUUID(),
        activation_block: head.number,
        activation_hash: head.hash,
        wallets: local.wallets,
        confirmations: local.confirmations ?? 2,
        window: local.window ?? 12,
        lag_blocks: local.lag_blocks ?? 32,
        ctf_controls: local.ctf_controls ?? mode === 'shadow'
      });
      // Initializing an existing checkpoint fails; it cannot reset a cursor.
      store = openCheckpoint(directory, config, { initialize: true });
      writePrivateFile(path.join(directory, 'activation.json'), JSON.stringify(config.record) + '\n', true);
      console.log(
        JSON.stringify({ kind: 'C_ACTIVATED', mode, block: config.block, wallets: config.wallets.length })
      );
      return;
    }
    const config = readActivationFile(directory);
    if (config.mode !== mode) throw Error('C_ACTIVATION_MODE_MISMATCH');
    store = openCheckpoint(directory, config);
    await observe({ config, directory, store, rpc, duration });
  } finally {
    rpc.close();
    store?.close();
  }
}

async function observe({ config, directory, store, rpc, duration }) {
  const started = Date.now();
  const isShadow = config.mode === 'shadow';
  const windowEnd = isShadow ? started + duration : null;
  const bridge = isShadow
    ? openShadow(config, directory)
    : connectPolygonBridge({
        root: process.env.POLYSNIPE_C_FAST_STATE_DIR ?? '',
        config,
        onScope: (row) => console.log(JSON.stringify({ kind: 'C_SCOPE_UPDATE', ...row }))
      });
  let journal;
  let period;
  let deadline;
  let immediate;
  let current;
  let lastError = null;
  let status = null;
  let reason = null;
  let end;
  const stopped = new Promise((resolve) => {
    end = resolve;
  });
  function save() {
    const cursor = store.cursor();
    const scope = isShadow ? null : bridge.currentScope();
    writePrivateFile(
      path.join(directory, 'health.json'),
      JSON.stringify({
        at_ms: Date.now(),
        started_at_ms: started,
        mode: config.mode,
        wallet_count: scope?.wallets.size ?? config.wallets.length,
        ...(isShadow ? {} : { scope_version: scope?.version ?? 0, scope_ready: !!scope }),
        ctf_controls: config.ctfControls,
        activation_block: config.block,
        last_processed_block: cursor.number,
        last_processed_timestamp: cursor.timestamp,
        window_end_ms: windowEnd,
        confirmations: config.confirmations,
        reason,
        health: status,
        error: lastError,
        metrics: store.metrics()
      }) + '\n'
    );
  }
  function stop(why) {
    if (reason) return;
    reason = why;
    clearInterval(period);
    clearTimeout(deadline);
    clearTimeout(immediate);
    rpc.close();
    end();
  }
  const onSignal = () => stop('OPERATOR_STOP');
  try {
    if (isShadow) journal = openShadowJournal(directory);
    const observer = createObserver({
      config,
      store,
      rpc,
      scopeBridge: isShadow ? null : bridge,
      submit: async (envelope, key) => {
        if (reason) throw Error('C_STOPPING');
        return bridge.submit(envelope, key);
      },
      report(row) {
        if (row.kind === 'head') {
          if (row.lag_alert && !status?.lag_alert) console.warn('C_HEAD_LAG');
          status = row;
        }
        journal?.record(row);
      }
    });
    async function cycle() {
      try {
        rpc.maintainWatcher();
        const result = await observer.advance();
        lastError = null;
        if (result.more && !reason) immediate = setTimeout(wake, 250);
      } catch (error) {
        if (reason) return;
        const code = errorCode(error);
        if (lastError !== code) console.warn(code);
        lastError = code;
        if (!/^C_(RPC_|BRIDGE_|QUEUE_ACK_)/.test(code)) stop(code);
      }
      try {
        save();
      } catch {
        stop('C_STATUS_WRITE_FAILED');
      }
    }
    function wake() {
      if (current || reason) return;
      current = cycle().finally(() => {
        current = null;
      });
    }
    process.once('SIGTERM', onSignal);
    process.once('SIGINT', onSignal);
    if (isShadow) deadline = setTimeout(() => stop('DURATION_COMPLETED'), duration + SHADOW_TAIL_MS);
    period = setInterval(wake, 4000);
    rpc.watch(wake);
    wake();
    await stopped;
    await current;
    save();
    if (reason.startsWith('C_')) process.exitCode = 1;
  } finally {
    stop('C_CLOSED');
    process.removeListener('SIGTERM', onSignal);
    process.removeListener('SIGINT', onSignal);
    journal?.close();
    bridge.close();
  }
}

try {
  await main();
} catch (error) {
  console.error(errorCode(error));
  process.exitCode = 1;
}
