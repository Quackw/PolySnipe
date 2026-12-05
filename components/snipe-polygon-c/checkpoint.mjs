import path from 'node:path';
import Database from 'better-sqlite3';
import {
  checkPrivateFile,
  createPrivateFile,
  privateDirectory
} from '../snipe-v3-combined/private-files.mjs';

export const FORK_HISTORY = 256;
const outcomes = ['ACCEPTED', 'DUPLICATE', 'BLOCKED', 'REJECTED', 'ALREADY_COMMITTED', 'CONTROL_ONLY'];

function privateSqlite(file, create) {
  if (create) createPrivateFile(file);
  else checkPrivateFile(file);
  try {
    checkPrivateFile(file + '-journal');
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  const db = new Database(file, { fileMustExist: true, timeout: 0 });
  try {
    if (db.pragma('journal_mode', { simple: true }) !== 'delete') throw Error('C_SQLITE_JOURNAL_INVALID');
    db.pragma('synchronous = FULL');
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

export function openCheckpoint(directory, activation, { initialize = false } = {}) {
  privateDirectory(directory);
  const lock = privateSqlite(path.join(directory, 'source.lock.sqlite'), true);
  let db;
  try {
    lock.exec('BEGIN EXCLUSIVE');
    db = privateSqlite(path.join(directory, 'checkpoint.sqlite'), initialize);
    if (initialize) {
      db.exec(`
        CREATE TABLE checkpoint (
          id INTEGER PRIMARY KEY CHECK(id = 1),
          policy TEXT NOT NULL,
          number INTEGER NOT NULL,
          hash TEXT NOT NULL,
          timestamp INTEGER
        );
        CREATE TABLE blocks (number INTEGER PRIMARY KEY, hash TEXT NOT NULL, timestamp INTEGER);
        CREATE TABLE attempts (
          block INTEGER NOT NULL, hash TEXT NOT NULL, action TEXT NOT NULL,
          outcome TEXT NOT NULL, PRIMARY KEY (hash, action)
        );
        CREATE INDEX attempts_by_block ON attempts(block);
        CREATE TABLE metrics (key TEXT PRIMARY KEY, count INTEGER NOT NULL);
      `);
      db.transaction(() => {
        db.prepare('INSERT INTO checkpoint VALUES (1, ?, ?, ?, NULL)').run(
          activation.fingerprint,
          activation.block,
          activation.blockHash
        );
        db.prepare('INSERT INTO blocks VALUES (?, ?, NULL)').run(activation.block, activation.blockHash);
      }).immediate();
    }
    const get = db.prepare('SELECT number, hash, timestamp FROM checkpoint WHERE id=1 AND policy=?');
    const cursor = () => get.get(activation.fingerprint);
    if (!cursor() || cursor().number < activation.block) throw Error('C_CHECKPOINT_POLICY_MISMATCH');
    const update = db.prepare('UPDATE checkpoint SET number=?,hash=?,timestamp=? WHERE id=1');
    const block = db.prepare('INSERT INTO blocks VALUES (?, ?, ?)');
    const addMetric = db.prepare(`
      INSERT INTO metrics VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET count=count+excluded.count
    `);
    const metric = (kind, count = 1) => addMetric.run(kind, count);
    const insertIntent = db.prepare("INSERT OR IGNORE INTO attempts VALUES (?, ?, ?, 'UNCONFIRMED_ACK')");
    const disposition = db.prepare('SELECT outcome FROM attempts WHERE hash=? AND action=?');
    const updateOutcome = db.prepare(
      "UPDATE attempts SET outcome=? WHERE hash=? AND action=? AND outcome='UNCONFIRMED_ACK'"
    );
    const saveOutcome = db.transaction((header, key, outcome) => {
      if (!outcomes.includes(outcome)) throw Error('C_QUEUE_ACK_INVALID');
      if (updateOutcome.run(outcome, header.hash, key).changes !== 1)
        throw Error('C_CHECKPOINT_ACK_NO_INTENT');
      metric('queue_' + outcome.toLowerCase());
    });
    const saveBlock = db.transaction((header) => {
      const previous = cursor();
      if (header.number !== previous.number + 1 || header.parentHash !== previous.hash)
        throw Error('C_CHECKPOINT_NONCONTIGUOUS');
      if (
        db
          .prepare("SELECT 1 FROM attempts WHERE block=? AND hash=? AND outcome='UNCONFIRMED_ACK' LIMIT 1")
          .get(header.number, header.hash)
      )
        throw Error('C_CHECKPOINT_ACK_PENDING');
      block.run(header.number, header.hash, header.timestamp);
      update.run(header.number, header.hash, header.timestamp);
      const before = header.number - FORK_HISTORY;
      db.prepare('DELETE FROM blocks WHERE number<?').run(before);
      db.prepare('DELETE FROM attempts WHERE block<?').run(before);
      metric('processed_blocks');
    });
    const rewind = db.transaction((ancestor) => {
      if (
        ancestor.number < activation.block ||
        ancestor.number > cursor().number ||
        !db.prepare('SELECT 1 FROM blocks WHERE number=? AND hash=?').get(ancestor.number, ancestor.hash)
      )
        throw Error('C_REORG_ANCESTOR_INVALID');
      const orphaned = db
        .prepare('SELECT hash,action,outcome FROM attempts WHERE block>?')
        .all(ancestor.number);
      const displaced = db
        .prepare('SELECT outcome, COUNT(*) AS n FROM attempts WHERE block>? GROUP BY outcome')
        .all(ancestor.number);
      for (const { outcome, n } of displaced) metric('orphaned_' + outcome.toLowerCase(), n);
      metric('reorgs');
      metric('reorg_blocks', cursor().number - ancestor.number);
      db.prepare('DELETE FROM attempts WHERE block>?').run(ancestor.number);
      db.prepare('DELETE FROM blocks WHERE number>?').run(ancestor.number);
      update.run(ancestor.number, ancestor.hash, ancestor.timestamp);
      return orphaned;
    });
    const discardForkAttempts = db.transaction((header) => {
      const old = db
        .prepare('SELECT outcome, COUNT(*) AS n FROM attempts WHERE block=? AND hash!=? GROUP BY outcome')
        .all(header.number, header.hash);
      if (!old.length) return [];
      const orphaned = db
        .prepare('SELECT hash,action,outcome FROM attempts WHERE block=? AND hash!=?')
        .all(header.number, header.hash);
      for (const { outcome, n } of old) metric('orphaned_' + outcome.toLowerCase(), n);
      metric('reorgs');
      metric('reorg_pending_blocks');
      db.prepare('DELETE FROM attempts WHERE block=? AND hash!=?').run(header.number, header.hash);
      return orphaned;
    });
    const maximum = db.prepare(
      'INSERT INTO metrics VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET count=MAX(count,excluded.count)'
    );
    return {
      cursor,
      ancestors: () => db.prepare('SELECT number,hash,timestamp FROM blocks ORDER BY number DESC').all(),
      intent: (header, key) => insertIntent.run(header.number, header.hash, key),
      disposition: (header, key) => disposition.get(header.hash, key)?.outcome ?? null,
      saveOutcome: (header, key, outcome) => saveOutcome.immediate(header, key, outcome),
      saveBlock: (header) => saveBlock.immediate(header),
      rewind: (ancestor) => rewind.immediate(ancestor),
      discardForkAttempts: (header) => discardForkAttempts.immediate(header),
      metric,
      maximum: (key, n) => maximum.run(key, n),
      metrics: () =>
        Object.fromEntries(
          db
            .prepare('SELECT key,count FROM metrics')
            .all()
            .map((r) => [r.key, r.count])
        ),
      close() {
        try {
          db.close();
        } finally {
          lock.close();
        }
      }
    };
  } catch (error) {
    db?.close();
    lock.close();
    throw error;
  }
}
