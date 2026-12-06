import assert from 'node:assert/strict';
import { createHmac, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { createFastBridgeOwner } from '../snipe-v3-combined/fast-bridge-owner.mjs';
import { createBBridgeReceiver } from '../snipe-v3-readiness/b-bridge.mjs';
import { serveBChannel } from '../snipe-v3-readiness/bridge-stream.mjs';
import { connectPolygonBridge } from './bridge.mjs';
import { openCheckpoint } from './checkpoint.mjs';
import { validateActivation } from './config.mjs';
import { createObserver } from './observe.mjs';
import { hash, header, mockPolygon, wallet } from './test-fixture.mjs';

function fixtureActivation() {
  return validateActivation({
    version: 1,
    mode: 'live',
    run_id: 'polygon-c-synthetic-scope',
    activation_block: 100,
    activation_hash: hash(100),
    wallets: [wallet(1)],
    confirmations: 1,
    window: 4,
    lag_blocks: 32
  });
}

test(
  'forged, malformed, rolled back and wrong-session scope updates close C without applying',
  { timeout: 10000 },
  async (t) => {
    const root = fs.mkdtempSync('/tmp/pc-scope-');
    const dir = path.join(root, 'polygon-c-private');
    fs.mkdirSync(dir, { mode: 0o700 });
    const socketPath = path.join(dir, 'polygon-c-ingress.sock');
    const key = Buffer.alloc(32, 3);
    fs.writeFileSync(path.join(dir, 'bridge.key'), key, { mode: 0o600 });
    const config = fixtureActivation();
    const owner = createFastBridgeOwner({
      source: 'C',
      scopeFingerprint: config.fingerprint,
      isReady: () => true,
      dispatch: () => assert.fail('unexpected submission')
    });
    const receiver = createBBridgeReceiver({
      source: 'C',
      runId: config.runId,
      scopeFingerprint: config.fingerprint,
      key,
      owner
    });
    let client;
    let nonce;
    let initial;
    const server = net.createServer((stream) => {
      client = stream;
      serveBChannel({
        stream,
        getWallets: () => config.wallets,
        receiver: {
          ...receiver,
          challenge() {
            const challenge = receiver.challenge();
            nonce = challenge.nonce;
            return challenge;
          },
          scopeUpdate(wallets) {
            initial = receiver.scopeUpdate(wallets);
            return initial;
          }
        }
      });
    });
    const applied = [];
    const bridge = connectPolygonBridge({ root, config, onScope: (row) => applied.push(row) });
    t.after(async () => {
      bridge.close();
      client?.destroy();
      receiver.close();
      await new Promise((resolve) => server.close(resolve));
      fs.rmSync(root, { recursive: true, force: true });
    });
    await new Promise((resolve) => server.listen(socketPath, resolve));
    fs.chmodSync(socketPath, 0o600);
    function signed(wallets, frameNonce = nonce) {
      const revision = 2;
      // Intentionally permit invalid synthetic addresses in an otherwise valid MAC.
      const parts = ['RTDS_B_SCOPE_V1', config.runId, frameNonce, revision, wallets];
      const mac = createHmac('sha256', key).update(JSON.stringify(parts)).digest('hex');
      return { kind: 'SCOPE_UPDATE', revision, wallets, mac };
    }
    const cases = [
      () => ({ ...signed([wallet(3)]), mac: '0'.repeat(64) }),
      () => signed(['not-a-wallet']),
      () => initial,
      () => signed([wallet(3)], randomBytes(32).toString('hex'))
    ];
    for (const [i, invalid] of cases.entries()) {
      const snapshot = await bridge.waitForScope();
      assert.equal(snapshot.version, 1);
      assert.deepEqual([...snapshot.wallets], config.wallets);
      const closed = once(client, 'close');
      client.write(JSON.stringify(invalid()) + '\n');
      await closed;
      assert.equal(bridge.currentScope(), null);
      assert.deepEqual([...snapshot.wallets], config.wallets);
      assert.equal(applied.length, i + 1);
    }
    assert.equal((await bridge.waitForScope()).version, 1);
  }
);

function observerFixture(t, { beforeLogs, submit }) {
  const dir = fs.mkdtempSync('/tmp/pc-cursor-');
  const config = fixtureActivation();
  const chain = mockPolygon({ beforeLogs });
  let store = openCheckpoint(dir, config, { initialize: true });
  let snapshot = { version: 1, wallets: new Set(config.wallets) };
  const observer = () =>
    createObserver({
      config,
      store,
      rpc: chain.rpc,
      submit,
      scopeBridge: { waitForScope: async () => snapshot, currentScope: () => snapshot }
    });
  let current = observer();
  t.after(() => {
    store.close();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  return {
    chain,
    updateScope(wallets) {
      snapshot = { version: snapshot.version + 1, wallets: new Set(wallets) };
    },
    advance: () => current.advance(),
    cursor: () => store.cursor().number,
    unresolved(header, action) {
      return store.disposition(header, action);
    },
    simulateOldCheckpoint() {
      store.close();
      const db = new Database(path.join(dir, 'checkpoint.sqlite'));
      try {
        db.exec('DROP TABLE pending_wallets');
      } finally {
        db.close();
      }
      store = openCheckpoint(dir, config);
      current = observer();
    }
  };
}

test('a scope revision during eth_getLogs retries from the uncommitted cursor', async (t) => {
  let update;
  const received = [];
  const f = observerFixture(t, {
    beforeLogs() {
      update?.();
      update = null;
    },
    submit(envelope) {
      received.push(envelope.payload.proxyWallet);
      return 'ACCEPTED';
    }
  });
  f.chain.add(header(101), { n: 901, wallet: wallet(3) });
  f.chain.add(header(102));
  update = () => f.updateScope([wallet(1), wallet(3)]);
  await assert.rejects(f.advance(), /C_BRIDGE_SCOPE_CHANGED/);
  assert.equal(f.cursor(), 100);
  assert.deepEqual(received, []);
  assert.equal((await f.advance()).processed, 101);
  assert.deepEqual(received, [wallet(3)]);
});

for (const legacy of [false, true]) {
  test(`scope removal preserves an uncertain ${legacy ? 'legacy' : 'current'} ACK without resubmitting`, async (t) => {
    let action;
    let submits = 0;
    const f = observerFixture(t, {
      submit(_envelope, key) {
        action = key;
        submits++;
        throw Error('C_QUEUE_ACK_UNCERTAIN');
      }
    });
    const block = header(101);
    f.chain.add(block, { n: 902 });
    f.chain.add(header(102));
    await assert.rejects(f.advance(), /C_QUEUE_ACK_UNCERTAIN/);
    assert.equal(f.cursor(), 100);
    assert.equal(f.unresolved(block, action), 'UNCONFIRMED_ACK');
    if (legacy) f.simulateOldCheckpoint();
    f.updateScope([]);
    assert.equal((await f.advance()).processed, 101);
    assert.equal(f.unresolved(block, action), 'ACK_UNCERTAIN_SCOPE_REMOVED');
    assert.equal(submits, 1);
    // An empty scope never issues a wildcard log query. The older attempt
    // needs one lookup with its activation filter to identify the wallet.
    assert.deepEqual(
      f.chain.ranges.map(({ from }) => from),
      legacy ? [101, 101] : [101]
    );
  });
}
