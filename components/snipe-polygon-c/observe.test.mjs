import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { createObserver, readActivation } from './observe.mjs';
import { createPolygonRpc } from './rpc.mjs';
import { validateActivation } from './config.mjs';
import { openCheckpoint } from './checkpoint.mjs';
import { EXCHANGE, ORDER_FILLED, hexQuantity, walletTopic } from './fills.mjs';
import { fill, hash, header, wallet } from './test-fixture.mjs';

function jig(t, { confirmations = 0, onSubmit, window = 4 } = {}) {
  const directory = fs.mkdtempSync('/tmp/pc-check-');
  const config = validateActivation({
    version: 1,
    mode: 'shadow',
    run_id: 'polygon-c-synthetic-test',
    activation_block: 100,
    activation_hash: hash(100),
    wallets: [wallet(1)],
    confirmations,
    window,
    lag_blocks: 2
  });
  let store = openCheckpoint(directory, config, { initialize: true });
  let clock = 0;
  const requests = [];
  const headers = new Map([[100, header(100)]]);
  const receipts = new Map();
  const activeLogs = new Map();
  const unavailable = new Set();
  const rangeLimits = new Set();
  const badReceipts = new Set();
  const seen = [];
  const reports = [];
  const providers = [1, 2].map((n) => ({
    http: 'https://rpc' + n + '.invalid',
    ws: 'wss://ws' + n + '.invalid'
  }));
  const rpc = createPolygonRpc(providers, {
    monotonic: () => clock,
    onMetric: (k) => store.metric(k),
    async fetchImpl(url, options) {
      requests.push({ hostname: url.hostname, body: JSON.parse(options.body) });
      if (unavailable.has(url.hostname)) return new Response('', { status: 429 });
      function reply({ id, method, params }) {
        let result;
        if (method === 'eth_chainId') result = '0x89';
        if (method === 'eth_getBlockByNumber') {
          const n = params[0] === 'latest' ? Math.max(...headers.keys()) : Number(params[0]);
          const block = headers.get(n);
          result = block
            ? { ...block, number: hexQuantity(n), timestamp: hexQuantity(block.timestamp) }
            : null;
        }
        if (method === 'eth_getLogs') {
          assert.deepEqual(params[0].topics, [ORDER_FILLED, null, [walletTopic(wallet(1))]]);
          assert.equal(params[0].address, EXCHANGE);
          const from = Number(params[0].fromBlock);
          const to = Number(params[0].toBlock);
          if (to > from && rangeLimits.has(url.hostname))
            return { jsonrpc: '2.0', id, error: { code: -32005 } };
          result = [...activeLogs]
            .filter(([block]) => block >= from && block <= to)
            .flatMap(([, logs]) => logs);
        }
        if (method === 'eth_getTransactionReceipt')
          result = badReceipts.has(params[0]) ? null : (receipts.get(params[0]) ?? null);
        return { jsonrpc: '2.0', id, result };
      }
      const call = JSON.parse(options.body);
      return Response.json(Array.isArray(call) ? call.map(reply) : reply(call));
    }
  });
  function observer() {
    return createObserver({
      config,
      store,
      rpc,
      async submit(envelope, key) {
        const outcome = (await onSubmit?.(envelope, key)) ?? 'ACCEPTED';
        seen.push({ key, envelope });
        return outcome;
      },
      report: (row) => reports.push(row)
    });
  }
  let runner = observer();
  function add(block, ...ns) {
    headers.set(block.number, block);
    activeLogs.set(
      block.number,
      ns.map((n) => {
        const { receipt, log } = fill({ block, n });
        receipts.set(hash(n), receipt);
        return log;
      })
    );
  }
  t.after(() => {
    rpc.close();
    store.close();
    fs.rmSync(directory, { recursive: true, force: true });
  });
  return {
    config,
    requests,
    rpc,
    add,
    unavailable,
    rangeLimits,
    badReceipts,
    seen,
    reports,
    advance: () => runner.advance(),
    cursor: () => store.cursor(),
    metrics: () => store.metrics(),
    jump: (ms) => {
      clock += ms;
    },
    restart() {
      store.close();
      store = openCheckpoint(directory, config);
      runner = observer();
    }
  };
}

test('RPC backoff, failover and restart catch up contiguously with one action per transaction', async (t) => {
  const f = jig(t);
  f.add(header(100), 1000);
  f.add(header(101), 1001);
  f.add(header(102), 1002);
  f.add(header(103));
  f.unavailable.add('rpc1.invalid');
  f.unavailable.add('rpc2.invalid');
  await assert.rejects(f.advance(), /C_RPC_429/);
  assert.equal(f.cursor().number, 100);
  assert.equal(f.seen.length, 0);
  const failed = f.requests.length;
  await assert.rejects(f.advance(), /C_RPC_BACKOFF/);
  assert.equal(f.requests.length, failed);
  f.unavailable.delete('rpc2.invalid');
  f.rangeLimits.add('rpc2.invalid');
  f.jump(31000);
  await f.advance();
  assert.equal(f.metrics().rpc_failover, 1);
  assert.equal(f.metrics().rpc_subranges, 2);
  assert.deepEqual(
    f.seen.map((x) => x.envelope.payload.transactionHash),
    [hash(1001), hash(1002)]
  );
  f.restart();
  await f.advance();
  assert.equal(f.seen.length, 2);
  assert.equal(f.cursor().number, 103);
});

test('a lost queue ACK leaves the cursor behind; confirmed attempts survive restart', async (t) => {
  let fail = true;
  const f = jig(t, {
    onSubmit(envelope) {
      if (envelope.payload.transactionHash === hash(202) && fail) throw Error('C_QUEUE_ACK_UNCERTAIN');
    }
  });
  f.add(header(101), 201, 202);
  await assert.rejects(f.advance(), /C_QUEUE_ACK_UNCERTAIN/);
  assert.equal(f.cursor().number, 100);
  f.restart();
  fail = false;
  await f.advance();
  assert.equal(f.cursor().number, 101);
  assert.deepEqual(
    f.seen.map((x) => x.envelope.payload.transactionHash),
    [hash(201), hash(202)]
  );
});

test('null receipts fail closed before any submit and the same block is readable later', async (t) => {
  const f = jig(t);
  f.add(header(101), 301);
  f.badReceipts.add(hash(301));
  await assert.rejects(f.advance(), /C_RPC_RECEIPT_INCOMPLETE/);
  assert.equal(f.seen.length, 0);
  assert.equal(f.cursor().number, 100);
  f.badReceipts.clear();
  f.jump(2000);
  await f.advance();
  assert.equal(f.seen.length, 1);
});

for (const confirmations of [0, 1, 2]) {
  test(`a fork after seeing the old head at N=${confirmations}`, async (t) => {
    const f = jig(t, { confirmations });
    f.add(header(101), 501);
    await f.advance();
    assert.equal(f.seen.length, confirmations === 0 ? 1 : 0);
    f.add(header(101, 701, 100), 502);
    f.add(header(102, 702, 701));
    f.add(header(103, 703, 702));
    await f.advance();
    assert.equal(f.cursor().number, 103 - confirmations);
    assert.equal(f.seen.at(-1).envelope.payload.transactionHash, hash(502));
    assert.equal(
      f.seen.some((x) => x.envelope.payload.transactionHash === hash(501)),
      confirmations === 0
    );
    assert.equal(f.metrics().orphaned_accepted ?? 0, confirmations === 0 ? 1 : 0);
  });
}

test('activation is based on the head corroborated by both providers', async (t) => {
  const f = jig(t);
  f.add(header(101), 2001);
  assert.equal((await readActivation(f.rpc)).number, 101);
  assert.ok(f.requests.some((x) => x.hostname === 'rpc1.invalid'));
  assert.ok(f.requests.some((x) => x.hostname === 'rpc2.invalid'));
  f.unavailable.add('rpc2.invalid');
  await assert.rejects(readActivation(f.rpc), /C_RPC_429/);
});

test('the same private checkpoint cannot be taken twice or reopened with a new activation policy', (t) => {
  const directory = fs.mkdtempSync('/tmp/pc-private-');
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const config = validateActivation({
    version: 1,
    mode: 'live',
    run_id: 'polygon-c-synthetic-lock',
    activation_block: 100,
    activation_hash: hash(100),
    wallets: [wallet(1)],
    confirmations: 2,
    window: 8,
    lag_blocks: 32
  });
  const first = openCheckpoint(directory, config, { initialize: true });
  try {
    assert.throws(() => openCheckpoint(directory, config), /locked/);
  } finally {
    first.close();
  }
  assert.throws(
    () => openCheckpoint(directory, { ...config, fingerprint: '0'.repeat(64) }),
    /C_CHECKPOINT_POLICY_MISMATCH/
  );
  fs.renameSync(path.join(directory, 'checkpoint.sqlite'), path.join(directory, 'other.sqlite'));
  fs.symlinkSync('other.sqlite', path.join(directory, 'checkpoint.sqlite'));
  assert.throws(() => openCheckpoint(directory, config), /PRIVATE_FILE_REQUIRED/);
});
