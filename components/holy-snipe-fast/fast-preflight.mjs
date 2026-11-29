import fs from 'node:fs';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { normalizeAddress } from './identity.mjs';
import { validateSendOnceConfig } from './send-once.mjs';
import { validateRedeemConfig } from './redeem.mjs';
import { checkPrivateFile, readPrivateFile } from '../snipe-v3-combined/private-files.mjs';

export function selectActiveSubscriptions(db, ownerIds) {
  return db.prepare(`SELECT s.proxy_address AS wallet,s.telegram_chat_id AS chat_id,
    s.notify_from_ts,a.name,a.pseudonym,a.profile_slug AS profileSlug
    FROM subscriptions s JOIN subscribers u ON u.id=s.subscriber_id
    JOIN tracked_accounts a ON a.proxy_address=s.proxy_address
    LEFT JOIN access_grants g ON g.telegram_user_id=u.telegram_user_id
    WHERE u.chat_type='private' AND u.telegram_chat_id=u.telegram_user_id
      AND (g.telegram_user_id IS NOT NULL OR u.telegram_user_id IN (${ownerIds.map(() => '?').join(',')}))`);
}

const digest = (value) => createHash('sha256').update(value).digest('hex');
const byPair = (a, b) => a.wallet.localeCompare(b.wallet) || a.recipient - b.recipient;

export function validateDualScope(bytes, pin, isOriginallyProtected) {
  if (!/^[a-f0-9]{64}$/.test(pin ?? '') || digest(bytes) !== pin) throw Error('DUAL_SCOPE_PIN');
  const { scope: pairs, fingerprint } = JSON.parse(bytes);
  if (!Array.isArray(pairs) || !pairs.length || pairs.length > 1000)
    throw Error('ALL_CURRENT_PROTECTION_REQUIRED');
  const seen = new Set();
  for (const pair of pairs) {
    if (
      normalizeAddress(pair.wallet) !== pair.wallet ||
      !Number.isSafeInteger(pair.recipient) ||
      pair.recipient <= 0 ||
      !Number.isSafeInteger(pair.notify_from_ts) ||
      pair.notify_from_ts < 0
    )
      throw Error('DUAL_SCOPE_INVALID');
    if (!isOriginallyProtected(pair.wallet, pair.recipient)) throw Error('ALL_CURRENT_PROTECTION_REQUIRED');
    const key = pair.wallet + '|' + pair.recipient;
    if (seen.has(key)) throw Error('DUAL_SCOPE_DUPLICATE');
    seen.add(key);
  }
  const scoped = [...pairs]
    .sort(byPair)
    .map(({ wallet, recipient, notify_from_ts }) => ({ wallet, recipient, notify_from_ts }));
  if (fingerprint !== digest(JSON.stringify(scoped))) throw Error('DUAL_SCOPE_FINGERPRINT');
  return fingerprint;
}

export function checkHandoffDbFile(file) {
  const st = checkPrivateFile(file);
  for (const suffix of ['-wal', '-shm', '-journal']) {
    try {
      checkPrivateFile(file + suffix);
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
    }
  }
  return st;
}

export function readHandoffScope({ root, db, ownerIds, botId, ttl, pin, enabled }) {
  if (
    !enabled ||
    fs.existsSync(path.join(root, 'SEND_ONCE_ROLLBACK')) ||
    fs.existsSync(path.join(root, 'RTDS_B_DISABLED'))
  )
    throw Error('FAST_HANDOFF_PROTECTION_DISABLED');
  const state = checkHandoffDbFile(path.join(root, 'state.db'));
  const read = (name) => readPrivateFile(path.join(root, name), 524_288);
  const protections = read('send-once-canary.json');
  const labels = read('wallet-labels.json');
  const redeem = read('redeem-config.json');
  const labelsObject = JSON.parse(labels);
  if (!labelsObject || typeof labelsObject !== 'object' || Array.isArray(labelsObject))
    throw Error('FAST_HANDOFF_LABELS_INVALID');
  validateRedeemConfig(JSON.parse(redeem));
  const { pairs } = validateSendOnceConfig(JSON.parse(protections), ownerIds, true);
  const scopeFingerprint = validateDualScope(read('dual-rtds-scope.json'), pin, (wallet, recipient) =>
    pairs.has(wallet + '|' + recipient)
  );
  const bridge = read('rtds-b-bridge.json');
  const cfg = JSON.parse(bridge);
  if (cfg.scope_fingerprint !== scopeFingerprint) throw Error('BRIDGE_SCOPE_MISMATCH');

  // Prepare the shared ledger and admission queries here without running a migration.
  db.prepare('SELECT event_key, chat_id, state, claim_token FROM deliveries LIMIT 0').all();
  db.prepare('SELECT action_key, chat_id, first_event_key FROM send_once_actions LIMIT 0').all();
  const subscriptions = selectActiveSubscriptions(db, ownerIds)
    .all(...ownerIds)
    .map((row) => {
      if (
        normalizeAddress(row.wallet) !== row.wallet ||
        !Number.isSafeInteger(row.chat_id) ||
        row.chat_id <= 0 ||
        !Number.isSafeInteger(row.notify_from_ts) ||
        row.notify_from_ts < 0
      )
        throw Error('FAST_HANDOFF_SUBSCRIPTION_INVALID');
      return { wallet: row.wallet, recipient: row.chat_id, notify_from_ts: row.notify_from_ts };
    })
    .sort(byPair);
  if (!subscriptions.length) throw Error('FAST_HANDOFF_SUBSCRIPTIONS_EMPTY');
  const signature = digest(
    JSON.stringify([
      state.dev,
      state.ino,
      botId,
      enabled,
      ttl,
      [...ownerIds].sort(),
      pin,
      digest(protections),
      digest(bridge),
      digest(labels),
      digest(redeem),
      subscriptions
    ])
  );
  return {
    signature,
    scopeFingerprint,
    cfg,
    wallets: [...new Set(subscriptions.map((pair) => pair.wallet))]
  };
}
