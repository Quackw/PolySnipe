import path from 'node:path';
import fs from 'node:fs';
import Database from 'better-sqlite3';
import { canonicalTrade, eventKey, formatAlert } from '../holy-snipe-fast/identity.mjs';
import { createSendOnce } from '../holy-snipe-fast/send-once.mjs';
import { createDirectAdmissionGate } from '../snipe-rtds-resilient/fast-direct-gate.mjs';
import { checkHandoffDbFile, selectActiveSubscriptions } from '../holy-snipe-fast/fast-preflight.mjs';
import { privateDirectory, readPrivateFile } from '../snipe-v3-combined/private-files.mjs';

// Only this dedicated snapshot is opened. No network, live queue, sender, or
// production-bot credentials are needed to exercise the real admission code.
export function openShadow(config, directory) {
  const copy = path.join(directory, 'fast-copy');
  privateDirectory(copy);
  checkHandoffDbFile(path.join(copy, 'state.db'));
  readPrivateFile(path.join(copy, 'send-once-canary.json'), 262144);
  const setup = JSON.parse(readPrivateFile(path.join(copy, 'shadow-copy.json'), 32768));
  if (
    setup?.isolated !== true ||
    !Array.isArray(setup.owner_ids) ||
    !setup.owner_ids.length ||
    setup.owner_ids.some((id) => !Number.isSafeInteger(id) || id <= 0)
  )
    throw Error('C_SHADOW_COPY_REQUIRED');
  const db = new Database(path.join(copy, 'state.db'), { fileMustExist: true, timeout: 0 });
  try {
    const select = selectActiveSubscriptions(db, setup.owner_ids);
    const wallets = new Set(config.wallets);
    const rows = () => select.all(...setup.owner_ids).filter((row) => wallets.has(row.wallet));
    const recipientMap = new Map();
    for (const row of rows()) recipientMap.set(row.wallet, [...(recipientMap.get(row.wallet) ?? []), row]);
    if (recipientMap.size !== wallets.size) throw Error('C_SHADOW_SCOPE_MISMATCH');
    const sendOnce = createSendOnce(db, {
      root: copy,
      ownerIds: setup.owner_ids,
      recipientMap,
      dynamicProtected: true,
      insert: db.prepare(`
        INSERT OR IGNORE INTO deliveries
        (event_key,chat_id,wallet,source_timestamp,first_seen_at_ms,message_html,next_at_ms)
        VALUES(?,?,?,?,?,?,?)
      `)
    });
    let enabled = true;
    const admit = createDirectAdmissionGate({
      db,
      sendOnce,
      isEnabled: () => enabled && !sendOnce.refreshRollback(),
      readCurrentPair: (wallet, chat) => rows().find((row) => row.wallet === wallet && row.chat_id === chat),
      allowNewPairHistoryBlock: true,
      disable: () => {
        enabled = false;
      }
    });
    return {
      submit(envelope, key) {
        if (!enabled) throw Error('C_SHADOW_ADMISSION_DISABLED');
        if (envelope.block_number <= config.block) return 'REJECTED';
        const trade = canonicalTrade(envelope.payload, envelope.payload.proxyWallet, 0);
        if (!trade) return 'REJECTED';
        const now = Date.now();
        const results = rows()
          .filter((row) => row.wallet === trade.wallet)
          .map((row) => admit(trade, row.chat_id, eventKey(trade), key, formatAlert(trade, row), now, now));
        if (!enabled) throw Error('C_SHADOW_ADMISSION_DISABLED');
        if (results.some((x) => x.kind === 'SEND_FIRST_ACTION')) return 'ACCEPTED';
        if (results.some((x) => x.kind === 'SUPPRESS_SAME_ACTION')) return 'DUPLICATE';
        return results.length ? 'BLOCKED' : 'REJECTED';
      },
      close() {
        db.close();
      }
    };
  } catch (error) {
    db.close();
    throw error;
  }
}

export function openShadowJournal(directory) {
  const file = path.join(directory, 'observations.jsonl');
  const { O_WRONLY, O_APPEND, O_CREAT, O_NOFOLLOW, O_NONBLOCK } = fs.constants;
  const fd = fs.openSync(file, O_WRONLY | O_APPEND | O_CREAT | O_NOFOLLOW | O_NONBLOCK, 0o600);
  try {
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.uid !== process.getuid() || (stat.mode & 0o777) !== 0o600 || stat.nlink !== 1)
      throw Error('C_SHADOW_JOURNAL_PRIVATE_FILE_REQUIRED');
    return {
      record(row) {
        if (row.kind === 'action' || row.kind === 'orphan') fs.writeSync(fd, JSON.stringify(row) + '\n');
      },
      close() {
        fs.closeSync(fd);
      }
    };
  } catch (error) {
    fs.closeSync(fd);
    throw error;
  }
}
