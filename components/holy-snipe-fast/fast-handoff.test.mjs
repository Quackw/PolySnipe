import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import Database from 'better-sqlite3';
import { ensureSchema } from '../snipe-v2-runtime/src/db/schema.js';
import { canonicalTrade, userActionKey } from './identity.mjs';
import { validateActivation } from '../snipe-polygon-c/config.mjs';
import { connectPolygonBridge } from '../snipe-polygon-c/bridge.mjs';
import { openCheckpoint } from '../snipe-polygon-c/checkpoint.mjs';
import { receiptActions, walletTopic } from '../snipe-polygon-c/fills.mjs';
import { createObserver } from '../snipe-polygon-c/observe.mjs';
import { fill, hash, header, mockPolygon, wallet } from '../snipe-polygon-c/test-fixture.mjs';

const fixture = fileURLToPath(new URL('./startup-network-fixture.mjs', import.meta.url));
const fast = fileURLToPath(new URL('./fast.mjs', import.meta.url));
const control = fileURLToPath(new URL('./fast-handoff.mjs', import.meta.url));
const bFixture = fileURLToPath(new URL('./fast-handoff-b-fixture.mjs', import.meta.url));
const digest = (data) => createHash('sha256').update(data).digest('hex');
const wallets = ['0x' + '1'.repeat(40), '0x' + '2'.repeat(40)];

function packet(n, wallet = wallets[0]) {
  return {
    topic: 'activity',
    type: 'trades',
    payload: {
      proxyWallet: wallet,
      transactionHash: '0x' + n.toString(16).padStart(64, '0'),
      side: n % 2 ? 'BUY' : 'SELL',
      timestamp: Math.floor(Date.now() / 1000),
      size: 1,
      price: 0.5,
      asset: 'fixture',
      title: 'Fixture action ' + n,
      slug: 'synthetic-market'
    }
  };
}
function action({ payload }) {
  return userActionKey(canonicalTrade(payload, payload.proxyWallet, 0));
}

function setup(t, ttl = 180_000, recipientIds = [101]) {
  // Keep Unix socket paths beneath macOS and Linux sockaddr_un limits.
  const temporary = fs.mkdtempSync('/tmp/ps-ho-');
  const root = path.join(temporary, 'f');
  const bState = path.join(temporary, 'b');
  const auditDir = path.join(temporary, 'a');
  for (const dir of [root, bState, auditDir, path.join(root, 'rtds-b-private')])
    fs.mkdirSync(dir, { mode: 0o700 });
  const dbFile = path.join(root, 'state.db');
  function write(file, data = '') {
    fs.writeFileSync(file, data, { mode: 0o600 });
  }
  write(dbFile);
  const children = [];
  let b;
  let bSeq = 0;
  function dbRun(work, readonly = true) {
    const db = new Database(dbFile, { readonly, fileMustExist: true, timeout: 500 });
    try {
      return work(db);
    } finally {
      db.close();
    }
  }
  const startMs = Date.now() - 60_000;
  const since = Math.floor(startMs / 1000);
  dbRun((db) => {
    ensureSchema(db);
    for (const wallet of wallets) {
      db.prepare('INSERT INTO tracked_accounts(proxy_address) VALUES(?)').run(wallet);
    }
    for (const recipient of recipientIds) {
      const { lastInsertRowid: user } = db
        .prepare(
          "INSERT INTO subscribers(telegram_user_id, telegram_chat_id, chat_type) VALUES(?,?,'private')"
        )
        .run(recipient, recipient);
      for (const wallet of wallets)
        db.prepare(`
        INSERT INTO subscriptions(subscriber_id, telegram_chat_id, proxy_address, created_by_user_id, notify_from_ts)
        VALUES(?,?,?,?,?)
      `).run(user, recipient, wallet, recipient, since);
    }
  }, false);
  const scope = wallets.flatMap((wallet) =>
    recipientIds.map((recipient) => ({ wallet, recipient, notify_from_ts: since }))
  );
  const fingerprint = digest(JSON.stringify(scope));
  const scopeJson = JSON.stringify({ scope, fingerprint });
  const mark = (name) => path.join(auditDir, name);
  write(path.join(root, 'dual-rtds-scope.json'), scopeJson);
  for (const [name, value] of Object.entries({
    'wallet-labels.json': {},
    ENABLE_CANARY: {},
    'menu-backlog-cleared': {},
    'send-once-canary.json': { version: 2, start_ms: startMs, subscriptions: scope },
    'redeem-config.json': { version: 1, start_ms: startMs, subscriptions: scope },
    'rtds-b-bridge.json': { run_id: 'handoff-copy', scope_fingerprint: fingerprint }
  }))
    write(path.join(root, name), JSON.stringify(value));
  fs.utimesSync(path.join(root, 'ENABLE_CANARY'), startMs / 1000, startMs / 1000);
  write(path.join(root, 'rtds-b-private', 'bridge.key'), Buffer.alloc(32, 1));
  write(path.join(bState, 'identity'));
  write(path.join(bState, 'known_hosts'));
  write(mark('a-0'));
  write(mark('a-1'));

  function launch(name, args, env = {}, ipc = false) {
    const child = spawn(process.execPath, args, {
      cwd: root,
      env: { PATH: process.env.PATH, PYTHONDONTWRITEBYTECODE: '1', ...env },
      stdio: ['ignore', 'pipe', 'pipe', ...(ipc ? ['ipc'] : [])]
    });
    const entry = { child, name, output: '', done: null };
    children.push(entry);
    for (const stream of [child.stdout, child.stderr])
      stream.setEncoding('utf8').on('data', (chunk) => {
        entry.output = (entry.output + chunk).slice(-10000);
      });
    entry.done = new Promise((resolve, reject) => {
      child.on('error', reject);
      child.on('exit', (code, signal) => resolve({ code, signal }));
    });
    return entry;
  }

  function start(slot, standby = false, extra = {}) {
    return launch('FAST-' + slot, ['--import', fixture, fast, ...(standby ? ['--standby'] : [])], {
      POLYSNIPE_FAST_ENABLE: '1',
      POLYSNIPE_FAST_STATE_DIR: root,
      POLYSNIPE_FAST_HANDOFF_SLOT: slot,
      POLYSNIPE_B_REPLAY_ENABLE: '1',
      POLYSNIPE_B_REPLAY_TTL_MS: String(ttl),
      TELEGRAM_BOT_TOKEN: 'fixture',
      EXPECTED_TELEGRAM_USERNAME: 'fixture_bot',
      OWNER_TELEGRAM_USER_IDS: recipientIds.join(','),
      FAST_RTDS_RESILIENT: '1',
      FAST_RTDS_B_ENABLED: '1',
      FAST_DUAL_SCOPE_SHA256: digest(scopeJson),
      FAST_FIXTURE_A_INPUT: mark('a-' + slot),
      FAST_FIXTURE_AUDIT_DIR: auditDir,
      ...extra
    });
  }

  function read(name, dir = root) {
    const file = path.join(dir, name);
    return fs.existsSync(file) ? JSON.parse(fs.readFileSync(file)) : null;
  }
  function request(slot) {
    return launch('handoff-command', [control, 'promote', slot], { POLYSNIPE_FAST_STATE_DIR: root });
  }
  function bStatus() {
    return new Promise((resolve, reject) => {
      const id = ++bSeq;
      const timer = setTimeout(() => {
        b.child.off('message', onMessage);
        reject(Error('B fixture status timeout'));
      }, 2000);
      function onMessage(message) {
        if (message.id !== id) return;
        clearTimeout(timer);
        b.child.off('message', onMessage);
        resolve(message.value);
      }
      b.child.on('message', onMessage);
      b.child.send({ kind: 'status', id });
    });
  }
  function audit() {
    const file = mark('telegram.jsonl');
    return fs.existsSync(file) ? fs.readFileSync(file, 'utf8').trim().split('\n').map(JSON.parse) : [];
  }
  function queue() {
    return dbRun((db) =>
      db
        .prepare(`SELECT a.action_key,d.state FROM send_once_actions a JOIN deliveries d
      ON d.event_key=a.first_event_key AND d.chat_id=a.chat_id ORDER BY a.action_key`)
        .all()
    );
  }
  async function until(check, description, timeout = 8000) {
    const deadline = performance.now() + timeout;
    while (performance.now() < deadline) {
      const value = await check();
      if (value) return value;
      await delay(40);
    }
    assert.fail(
      description + '\n' + children.map((entry) => entry.name + ' ' + entry.output.slice(-2200)).join('\n')
    );
  }
  const startB = () => {
    b = launch('B', [bFixture, root, bState, auditDir, String(ttl)], {}, true);
  };
  t.after(async () => {
    if (b?.child.connected) b.child.disconnect();
    for (const entry of children)
      if (entry !== b && entry.child.exitCode === null && entry.child.signalCode === null)
        entry.child.kill('SIGKILL');
    await Promise.all(children.map((entry) => entry.done));
    fs.rmSync(temporary, { recursive: true, force: true });
  });

  return {
    root,
    dbRun,
    start,
    startB,
    request,
    read,
    until,
    queue,
    bStatus,
    audit,
    hold: (name) => write(mark(name)),
    allow: (name) => fs.unlinkSync(mark(name)),
    emitB: (envelope) => b.child.send({ kind: 'frame', envelope }),
    emitA: (slot, envelope) => fs.appendFileSync(mark('a-' + slot), JSON.stringify(envelope) + '\n'),
    owner: () => read('fast-owner.json'),
    ready: (slot) => read('fast-standby-' + slot + '.json')?.phase === 'READY_FOR_HANDOFF',
    addWallet: (wallet, since) =>
      dbRun((db) => {
        db.prepare('INSERT INTO tracked_accounts(proxy_address) VALUES(?)').run(wallet);
        db.prepare(`
          INSERT INTO subscriptions(subscriber_id, telegram_chat_id, proxy_address, created_by_user_id, notify_from_ts)
          SELECT id, telegram_chat_id, ?, telegram_user_id, ? FROM subscribers
        `).run(wallet, since);
      }, false),
    removeWallet: (wallet) =>
      dbRun((db) => db.prepare('DELETE FROM subscriptions WHERE proxy_address=?').run(wallet), false)
  };
}

function setupC(t, root, { initialWallets = wallets, confirmations = 1 } = {}) {
  const directory = path.join(root, 'polygon-c-private');
  fs.mkdirSync(directory, { mode: 0o700 });
  fs.writeFileSync(path.join(directory, 'bridge.key'), Buffer.alloc(32, 2), { mode: 0o600 });
  const config = validateActivation({
    version: 1,
    mode: 'live',
    run_id: 'polygon-c-abc-fixture',
    activation_block: 100,
    activation_hash: hash(100),
    wallets: initialWallets,
    confirmations,
    window: 4,
    lag_blocks: 32
  });
  fs.writeFileSync(path.join(directory, 'activation.json'), JSON.stringify(config.record), { mode: 0o600 });
  const diagnostics = [];
  const c = connectPolygonBridge({ root, config, onScope: (row) => diagnostics.push(row) });
  t.after(() => c.close());
  return {
    c,
    config,
    diagnostics,
    directory,
    env: { FAST_POLYGON_C_ENABLED: '1', FAST_POLYGON_C_STATE_DIR: directory },
    socket: path.join(directory, 'polygon-c-ingress.sock')
  };
}

function onlyOnePoller(audit) {
  const open = new Map();
  for (const row of audit) {
    if (row.kind === 'POLL_START') {
      assert.ok(
        [...open].every(([pid, count]) => pid === row.pid || count === 0),
        'concurrent polling'
      );
      open.set(row.pid, (open.get(row.pid) ?? 0) + 1);
    }
    if (row.kind === 'POLL_END') {
      assert.ok(open.get(row.pid) > 0);
      open.set(row.pid, open.get(row.pid) - 1);
    }
  }
}

test(
  'full FAST accepts C and independent A/B through one queue for each recipient',
  { timeout: 25000 },
  async (t) => {
    const h = setup(t, 180000, [101, 102]);
    const { c, env, socket } = setupC(t, h.root, { confirmations: 2 });
    const fast = h.start('0', false, env);
    h.startB();
    await h.until(() => h.owner()?.bridge_ok && fs.existsSync(socket), 'A, B and C sockets are ready');
    h.dbRun((db) => {
      const cache = db.prepare('INSERT INTO market_metadata_cache VALUES (?,?,?)');
      const metadata = JSON.stringify({
        title: 'Cached Polygon title',
        slug: 'polygon-fixture',
        outcome: 'Yes'
      });
      for (const asset of ['76', '78']) cache.run('asset:' + asset, metadata, Date.now());
    }, false);

    function sourceFrames(
      n,
      owner = wallets[0],
      timestamp = Math.floor(Date.now() / 1000),
      number = 101,
      asset = '76'
    ) {
      const rtds = packet(n, owner);
      rtds.payload.asset = asset;
      rtds.payload.timestamp = timestamp;
      const block = { ...header(number), timestamp };
      const { receipt, log } = fill({
        block,
        n,
        wallet: owner,
        asset,
        side: rtds.payload.side,
        role: 'TAKER_AGGREGATE'
      });
      const [poly] = receiptActions({
        receipt,
        hash: hash(n),
        header: block,
        logHints: [log],
        wallets: new Set(wallets)
      });
      assert.equal(poly.key, action(rtds));
      return { rtds, polygon: poly.envelope, key: poly.key };
    }

    async function send(source, item) {
      if (source === 'A') h.emitA('0', item.rtds);
      if (source === 'B') h.emitB(item.rtds);
      if (source === 'C') await c.submit(item.polygon);
    }

    const isState = (key, state) =>
      h.queue().filter((row) => row.action_key === key && row.state === state).length === 2;
    const permutations = ['ABC', 'ACB', 'BAC', 'BCA', 'CAB', 'CBA'];
    for (const [i, order] of permutations.entries()) {
      const item = sourceFrames(710 + i);
      await send(order[0], item);
      await h.until(() => isState(item.key, 'DELIVERED'), 'first input delivered to two recipients');
      await send(order[1], item);
      await send(order[2], item);
    }
    const caught = sourceFrames(720, wallets[0], Math.floor(Date.now() / 1000) - 6, 101, '78');
    assert.equal(await c.submit(caught.polygon), 'ACCEPTED');
    await h.until(() => isState(caught.key, 'DELIVERED'), 'C ignores the RTDS reconnect edge');
    const cachedCards = h
      .audit()
      .filter((row) => row.kind === 'SEND_START' && row.text.includes('Cached Polygon title'));
    assert.equal(cachedCards.length, 2);

    const beforeActivation = sourceFrames(721, wallets[0], undefined, 100);
    assert.equal(await c.submit(beforeActivation.polygon), 'REJECTED');
    const early = sourceFrames(722, wallets[1]);
    h.dbRun(
      (db) =>
        db
          .prepare('UPDATE subscriptions SET notify_from_ts=? WHERE proxy_address=?')
          .run(early.rtds.payload.timestamp + 60, wallets[1]),
      false
    );
    assert.ok(['REJECTED', 'BLOCKED'].includes(await c.submit(early.polygon)));

    h.removeWallet(wallets[1]);
    const removed = sourceFrames(723, wallets[1]);
    assert.ok(['REJECTED', 'BLOCKED'].includes(await c.submit(removed.polygon)));
    h.hold('unknown-send');
    const unknown = sourceFrames(724);
    h.emitA('0', unknown.rtds);
    await h.until(
      () => isState(unknown.key, 'DELIVERY_UNKNOWN'),
      'Telegram ACK unconfirmed for both recipients'
    );
    h.allow('unknown-send');
    assert.equal(await c.submit(unknown.polygon), 'DUPLICATE');
    h.emitB(unknown.rtds);
    await delay(350);

    assert.ok(h.owner()?.bridge_ok, fast.output);
    assert.equal(h.queue().length, 16);
    assert.equal(h.audit().filter((row) => row.kind === 'SEND_START').length, 16);
    assert.ok(isState(unknown.key, 'DELIVERY_UNKNOWN'));
    fs.writeFileSync(path.join(h.root, 'POLYGON_C_DISABLED'), '', { mode: 0o600 });
    await h.until(() => !fs.existsSync(socket), 'C marker closes its socket');
    await assert.rejects(c.submit(sourceFrames(725).polygon), /C_BRIDGE_UNAVAILABLE|C_QUEUE_ACK_UNCERTAIN/);
    const afterDisable = sourceFrames(726);
    h.emitB(afterDisable.rtds);
    await h.until(() => isState(afterDisable.key, 'DELIVERED'), 'B delivery works with C disabled');
    assert.equal(h.audit().filter((row) => row.kind === 'SEND_START').length, 18);
    assert.ok(!fast.output.includes('UNEXPECTED_NETWORK_IN_FAST_STARTUP_FIXTURE'));
    onlyOnePoller(h.audit());
  }
);

test(
  'live Polygon scope follows SQLite subscriptions and the FAST handoff without rewinding C',
  { timeout: 30000 },
  async (t) => {
    const h = setup(t);
    const { c, config, diagnostics, directory, env, socket } = setupC(t, h.root, {
      initialWallets: [wallets[0]]
    });
    const checkpoint = openCheckpoint(directory, config, { initialize: true });
    t.after(() => checkpoint.close());
    const now = Math.floor(Date.now() / 1000) - 5;
    const added = wallet(3);
    h.dbRun((db) => {
      db.exec(`
        CREATE TABLE rtds_legacy_fences (
          event_key TEXT, chat_id INTEGER, wallet TEXT, source_timestamp INTEGER, before_ms INTEGER
        )
      `);
      db.prepare('INSERT INTO rtds_legacy_fences VALUES (?, ?, ?, ?, ?)').run(
        'synthetic-legacy',
        101,
        added,
        now + 2,
        (now + 3) * 1000
      );
    }, false);
    const old = h.start('0', false, env);
    h.startB();
    await h.until(() => h.owner()?.bridge_ok && fs.existsSync(socket), 'both inputs and C are ready');
    const chain = mockPolygon();
    const acks = [];
    const observer = createObserver({
      config,
      store: checkpoint,
      rpc: chain.rpc,
      scopeBridge: c,
      async submit(envelope, key) {
        const outcome = await c.submit(envelope);
        acks.push({ id: envelope.payload.transactionHash, key, outcome });
        return outcome;
      }
    });
    const block = (n) => ({ ...header(n), timestamp: now + n - 101 });
    const reconnected = wallet(4);
    chain.add(block(101), { wallet: added, n: 801 });
    chain.add(block(102));
    assert.equal((await observer.advance()).processed, 101);
    assert.deepEqual([...c.currentScope().wallets], wallets);
    assert.deepEqual(acks, []);

    h.addWallet(added, now + 2);
    await h.until(() => c.currentScope()?.wallets.has(added), 'FAST pushes a new wallet on the same session');
    assert.equal(c.currentScope().version, 2, JSON.stringify(diagnostics) + '\n' + old.output);
    chain.add(block(102), { wallet: added, n: 802 });
    chain.add(block(103), { wallet: added, n: 803 });
    chain.add(block(104), { wallet: added, n: 804 });
    chain.add(block(105));
    assert.equal((await observer.advance()).processed, 104);
    assert.deepEqual(
      acks.map(({ id, outcome }) => [id, outcome]),
      [
        [hash(802), 'REJECTED'],
        [hash(803), 'BLOCKED'],
        [hash(804), 'ACCEPTED']
      ]
    );
    const admitted = h.queue().find((row) => row.action_key === acks[2].key);
    assert.ok(['PENDING', 'DELIVERED'].includes(admitted?.state));
    assert.ok(acks.slice(0, 2).every(({ key }) => !h.queue().some((row) => row.action_key === key)));
    assert.deepEqual(
      chain.ranges.map(({ from }) => from),
      [101, 102]
    );

    h.removeWallet(added);
    await h.until(() => c.currentScope()?.wallets.has(added) === false, 'FAST pushes the removal');
    chain.add(block(105), { wallet: added, n: 805 });
    chain.add(block(106));
    assert.equal((await observer.advance()).processed, 105);
    assert.equal(acks.length, 3);
    assert.ok(!chain.ranges.at(-1).wallets.includes(walletTopic(added)));

    const disabled = path.join(h.root, 'POLYGON_C_DISABLED');
    fs.writeFileSync(disabled, '', { mode: 0o600 });
    await h.until(() => !c.currentScope() && !fs.existsSync(socket), 'previous C session has ended');
    h.addWallet(reconnected, now);
    chain.add(block(106), { wallet: reconnected, n: 806 });
    chain.add(block(107));
    await assert.rejects(observer.advance(), /C_BRIDGE_UNAVAILABLE/);
    assert.equal(checkpoint.cursor().number, 105);
    const next = h.start('1', true, env);
    await h.until(() => h.ready('1'), 'candidate FAST is ready for handoff');
    const request = h.request('1');
    assert.deepEqual(await request.done, { code: 0, signal: null }, request.output);
    await h.until(() => /FAST_HANDOFF_COMMITTED/.test(next.output), 'new FAST owns the queue');
    assert.deepEqual(await old.done, { code: 0, signal: null }, old.output);
    fs.unlinkSync(disabled);
    await h.until(() => fs.existsSync(socket), 'new owner has opened its C socket');
    assert.equal((await observer.advance()).processed, 106);
    assert.equal(c.currentScope().version, 1);
    assert.deepEqual([...c.currentScope().wallets], [...wallets, reconnected]);
    assert.deepEqual(
      acks.map(({ id }) => id),
      [hash(802), hash(803), hash(804), hash(806)]
    );
    assert.equal(acks[3].outcome, 'ACCEPTED');
    assert.deepEqual(
      diagnostics.map((row) => [row.scope_version, row.wallet_count]),
      [
        [1, 2],
        [2, 3],
        [3, 2],
        [1, 3]
      ]
    );
    for (const row of diagnostics) {
      assert.deepEqual(Object.keys(row).sort(), ['scope_fingerprint', 'scope_version', 'wallet_count']);
      assert.match(row.scope_fingerprint, /^[a-f0-9]{64}$/);
    }
    onlyOnePoller(h.audit());
  }
);

test(
  'full FAST handoff with an independent B process drains SENDING and delivers every captured action once',
  { timeout: 40_000 },
  async (t) => {
    const h = setup(t);
    const old = h.start('0');
    h.startB();
    await h.until(() => h.owner()?.bridge_ok, 'old FAST and B ready');

    h.hold('hold-send');
    const active = packet(1);
    h.emitB(active);
    await h.until(
      () => h.queue().some((row) => row.action_key === action(active) && row.state === 'SENDING'),
      'old FAST started one send'
    );
    const next = h.start('1', true);
    await h.until(() => h.ready('1'), 'standby ready while old is sending');
    assert.equal(h.queue()[0].state, 'SENDING');
    assert.ok(h.audit().every((row) => row.slot === '0'));

    h.hold('block-slot-1');
    const request = h.request('1');
    assert.deepEqual(await request.done, { code: 0, signal: null }, request.output);
    await h.until(() => h.owner()?.phase === 'DRAINING', 'old FAST begins draining');
    await delay(2300);
    const before = packet(2);
    h.emitB(before);
    await h.until(
      () => h.queue().some((row) => row.action_key === action(before)),
      'old FAST still admits B while draining'
    );
    assert.equal(h.queue().find((row) => row.action_key === action(active)).state, 'SENDING');
    h.allow('hold-send');

    await h.until(() => h.owner()?.slot === '1' && h.owner().phase === 'STARTING', 'new owns flushed queue');
    await h.until(async () => (await h.bStatus()).channel !== 'READY', 'original B relay closed');
    const during = Array.from({ length: 8 }, (_, index) => packet(20 + index));
    for (const event of during) h.emitB(event);
    const nextAOnly = packet(41);
    h.emitA('1', nextAOnly);
    h.emitA('1', during[0]);
    const bGap = await h.until(async () => {
      const status = await h.bStatus();
      return status.capture.counts.CAPTURED_ONLY === during.length ? status : null;
    }, 'B fsynced all events during channel loss');
    h.allow('block-slot-1');

    await h.until(
      () => h.owner()?.slot === '1' && h.owner()?.bridge_ok,
      'candidate committed after signed B readiness'
    );
    assert.deepEqual(await old.done, { code: 0, signal: null }, old.output);
    const expected = [active, before, ...during, nextAOnly].map(action).sort();
    await h.until(
      () => h.queue().length === expected.length && h.queue().every((row) => row.state === 'DELIVERED'),
      'all captured actions have an actual mock Telegram ACK'
    );
    assert.deepEqual(
      h.queue().map((row) => row.action_key),
      expected
    );
    const bReady = await h.bStatus();
    assert.equal(bGap.peer.generation, bReady.peer.generation);
    assert.equal(bReady.capture.failures, 0);
    assert.equal(bReady.replay.queued + bReady.replay.attention, during.length);
    assert.ok(bReady.replay.attention <= 1, 'only the duplicate staged by A can overlap a live claim');
    assert.ok(!bReady.capture.counts.CAPTURED_ONLY);
    assert.equal(h.audit().filter((row) => row.kind === 'SEND_START').length, expected.length);
    onlyOnePoller(h.audit());
    assert.match(next.output, /FAST_HANDOFF_COMMITTED/);
    assert.doesNotMatch(old.output + next.output, /UNEXPECTED_NETWORK/);
  }
);

test(
  'failed preflight and a dead successor leave the original FAST and B serving the same ledger',
  { timeout: 35_000 },
  async (t) => {
    const h = setup(t);
    const old = h.start('0');
    h.startB();
    await h.until(() => h.owner()?.bridge_ok, 'original active FAST');
    const original = h.owner().generation;
    const bad = h.start('1', true, { FAST_DUAL_SCOPE_SHA256: '0'.repeat(64) });
    assert.equal((await bad.done).code, 1, bad.output);
    assert.match(bad.output, /DUAL_SCOPE_PIN/);
    assert.equal(h.owner().generation, original);
    assert.ok(h.audit().every((row) => row.slot === '0'));
    const next = h.start('1', true);
    await h.until(() => h.ready('1'), 'replacement preflight');
    h.hold('block-slot-1');
    const req = h.request('1');
    assert.equal((await req.done).code, 0, req.output);
    await h.until(
      () => h.owner()?.slot === '1' && h.owner().phase === 'STARTING',
      'successor got exclusive lock'
    );
    await h.until(async () => (await h.bStatus()).channel !== 'READY', 'B records the handoff gap');
    const during = packet(71);
    h.emitB(during);
    await h.until(
      async () => (await h.bStatus()).capture.counts.CAPTURED_ONLY,
      'B captures through attempted promotion'
    );
    const seenByNewA = packet(72);
    h.emitA('1', seenByNewA);
    await h.until(
      () => h.queue().some((row) => row.action_key === action(seenByNewA) && row.state === 'PENDING'),
      'new A stores qualified input under the lock before enabling sends'
    );
    next.child.kill('SIGKILL');
    assert.equal((await next.done).signal, 'SIGKILL');
    await h.until(
      () => h.owner()?.generation === original && h.owner().bridge_ok,
      'same old process rolled back'
    );
    await h.until(
      () => h.queue().some((row) => row.action_key === action(during) && row.state === 'DELIVERED'),
      'B replay after rollback reaches original queue'
    );
    await h.until(
      () => h.queue().some((row) => row.action_key === action(seenByNewA) && row.state === 'DELIVERED'),
      'rollback uses the new owner’s already committed A queue entry'
    );
    assert.match(old.output, /FAST_HANDOFF_ROLLED_BACK/);
    assert.equal(h.audit().filter((row) => row.kind === 'SEND_START').length, 2);
    assert.equal((await h.bStatus()).peer.generation, 1);
  }
);

test(
  '13.5 seconds offline preserves live B and replays only fresh in-scope actions without repeating UNKNOWN',
  { timeout: 42_000 },
  async (t) => {
    const h = setup(t, 11_000);
    const old = h.start('0');
    h.startB();
    await h.until(() => h.owner()?.bridge_ok, 'initial B ready');
    h.hold('hold-send');
    const interrupted = packet(81);
    h.emitB(interrupted);
    await h.until(
      () => h.queue().some((row) => row.action_key === action(interrupted) && row.state === 'SENDING'),
      'original send has no ACK'
    );
    old.child.kill('SIGKILL');
    await old.done;
    h.allow('hold-send');
    await h.until(async () => (await h.bStatus()).channel !== 'READY', 'B channel down');
    const expired = packet(82);
    h.emitB(expired);
    await delay(11_000);
    const removed = packet(83, wallets[1]);
    const live = packet(84);
    const duplicate = packet(81);
    // Different fill representation, same user action and reservation.
    duplicate.payload.size = 3;
    for (const event of [removed, live, duplicate]) h.emitB(event);
    await h.until(
      async () => (await h.bStatus()).capture.counts.CAPTURED_ONLY === 4,
      'all four in durable B buffer'
    );
    h.removeWallet(wallets[1]);
    await delay(2500);
    h.start('0', true); // A committed slot can recover after a process crash.
    await h.until(() => h.owner()?.bridge_ok, 'FAST recovered and B scope authenticated', 12_000);
    const status = await h.until(async () => {
      const now = await h.bStatus();
      const counts = now.capture.counts;
      return counts.EXPIRED_OFFLINE === 1 &&
        counts.OUTSIDE_SCOPE_ON_REPLAY === 1 &&
        counts.OWNER_ATTENTION === 1 &&
        now.replay.queued === 1
        ? now
        : null;
    }, 'terminal and ACK states reconcile');
    await h.until(
      () => h.queue().some((row) => row.action_key === action(live) && row.state === 'DELIVERED'),
      'one new action delivered'
    );
    assert.equal(h.queue().length, 2);
    assert.equal(h.queue().find((row) => row.action_key === action(interrupted)).state, 'DELIVERY_UNKNOWN');
    assert.equal(h.audit().filter((row) => row.kind === 'SEND_START').length, 2);
    assert.equal(status.peer.generation, 1);
    assert.equal(status.capture.failures, 0);
  }
);
