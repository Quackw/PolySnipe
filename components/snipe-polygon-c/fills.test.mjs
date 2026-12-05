import assert from 'node:assert/strict';
import fs from 'node:fs';
import test from 'node:test';
import { canonicalTrade, userActionKey } from '../holy-snipe-fast/identity.mjs';
import { receiptActions } from './fills.mjs';
import { fill, hash, header, wallet } from './test-fixture.mjs';

test('all 191 audited shapes match separately translated Data API keys', () => {
  const sampled = JSON.parse(fs.readFileSync(new URL('./fixtures/audit-191.json', import.meta.url)));
  const block = header(101);
  assert.equal(sampled.cases.length, 191);
  assert.equal(sampled.positions.length, 22);
  const counts = {};
  for (const [index, [account, position, side, role, key]] of sampled.cases.entries()) {
    const n = index + 1;
    const owner = wallet(account);
    const args = { block, n, wallet: owner, role, side, asset: sampled.positions[position] };
    const { receipt, log } = fill(args);
    const actions = receiptActions({
      receipt,
      hash: hash(n),
      header: block,
      logHints: [log, log],
      wallets: new Set([owner])
    });
    assert.equal(actions.length, 1);
    assert.equal(actions[0].key, key);
    const trade = canonicalTrade(actions[0].envelope.payload, owner, 0, block.timestamp * 1000);
    assert.ok(trade);
    assert.equal(userActionKey(trade), key);
    assert.equal(trade.size, '5');
    assert.equal(trade.usdcSize, 2.5);
    counts[account + '_' + role] = (counts[account + '_' + role] ?? 0) + 1;
  }
  assert.deepEqual(counts, {
    '1_MAKER_FILL': 83,
    '1_TAKER_AGGREGATE': 47,
    '2_MAKER_FILL': 11,
    '2_TAKER_AGGREGATE': 50
  });
});

test('a maker fill and a taker order aggregate attribute exactly once to each order owner', () => {
  const block = header(102);
  const maker = fill({ block, n: 70, index: 1 });
  const taker = fill({ block, n: 70, index: 3, wallet: wallet(2), side: 'SELL', role: 'TAKER_AGGREGATE' });
  const receipt = { ...taker.receipt, logs: [maker.log, ...taker.receipt.logs] };
  const result = receiptActions({
    receipt,
    hash: hash(70),
    header: block,
    logHints: [taker.log, maker.log, maker.log],
    wallets: new Set([wallet(1), wallet(2)])
  });
  assert.deepEqual(
    result.map((x) => [x.envelope.payload.proxyWallet, x.envelope.payload.side, x.envelope.payload.size]),
    [
      [wallet(1), 'BUY', '5.000000'],
      [wallet(2), 'SELL', '5.000000']
    ]
  );
  assert.notEqual(result[0].key, result[1].key);
});

test('a forged or incomplete receipt cannot be used; an inconsistent aggregate is rejected', () => {
  const block = header(102);
  const { receipt, log } = fill({ block, n: 70, role: 'TAKER_AGGREGATE' });
  const args = { receipt, hash: hash(70), header: block, logHints: [log], wallets: new Set([wallet(1)]) };
  assert.throws(
    () => receiptActions({ ...args, receipt: { ...receipt, blockHash: hash(300) } }),
    /C_RECEIPT_NOT_CANONICAL/
  );
  assert.throws(
    () => receiptActions({ ...args, receipt: { ...receipt, logs: [] } }),
    /C_RPC_RECEIPT_INCOMPLETE/
  );
  receipt.logs[1].topics[1] = hash(999);
  const reasons = [];
  assert.equal(receiptActions({ ...args, onReject: (reason) => reasons.push(reason) }).length, 0);
  assert.deepEqual(reasons, ['C_TAKER_AGGREGATE_MISMATCH']);
});
