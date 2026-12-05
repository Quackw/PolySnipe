import { EXCHANGE, ORDER_FILLED, ORDERS_MATCHED, hexQuantity, walletTopic } from './fills.mjs';
export const wallet = (n) => '0x' + String(n).repeat(40);
export const hash = (n) => '0x' + n.toString(16).padStart(64, '0');
export const hexWord = (value) => BigInt(value).toString(16).padStart(64, '0');
export const header = (n, h = n, parent = h - 1) => ({
  number: n,
  hash: hash(h),
  parentHash: hash(parent),
  timestamp: 1780000000 + n
});

export function fill({
  block,
  n,
  wallet: owner = wallet(1),
  role = 'MAKER_FILL',
  asset = '76',
  side = 'BUY',
  index = 3
}) {
  const transactionHash = hash(n);
  const order = hash(n + 10000);
  const taker = wallet(9);
  const context = {
    blockNumber: hexQuantity(block.number),
    blockHash: block.hash,
    transactionHash,
    address: EXCHANGE,
    removed: false
  };
  const commonWords = [
    side === 'BUY' ? 0 : 1,
    asset,
    ...(side === 'BUY' ? [2500000, 5000000] : [5000000, 2500000])
  ];
  const row = {
    ...context,
    logIndex: hexQuantity(index),
    topics: [ORDER_FILLED, order, walletTopic(owner), walletTopic(taker)],
    data: '0x' + [...commonWords, 0, 0, 0].map(hexWord).join('')
  };
  const marker = {
    ...context,
    logIndex: hexQuantity(index + 1),
    topics: [ORDERS_MATCHED, order, walletTopic(owner)],
    data: '0x' + commonWords.map(hexWord).join('')
  };
  const logs = role === 'TAKER_AGGREGATE' ? [row, marker] : [row];
  return { receipt: { ...context, status: '0x1', logs }, log: row };
}
