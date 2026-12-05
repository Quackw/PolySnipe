import { userActionKey } from '../holy-snipe-fast/identity.mjs';

export const EXCHANGE = '0xe3333700ca9d93003f00f0f71f8515005f6c00aa';
export const CTF_EXCHANGES = Object.freeze([
  '0xe111180000d2663c0091e4f400237545b87b996b',
  '0xe2222d279d744050d28e00520010520000310f59'
]);
export const ORDER_FILLED = '0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee';
export const ORDERS_MATCHED = '0x174b3811690657c217184f89418266767c87e4805d09680c39fc9c031c0cab7c';
export const isAddress = (value) => typeof value === 'string' && /^0x[0-9a-f]{40}$/.test(value);
export const isHash = (value) => typeof value === 'string' && /^0x[0-9a-f]{64}$/.test(value);
const addressTopic = (value) => /^0x0{24}[0-9a-f]{40}$/.test(value ?? '');
const sideNames = ['BUY', 'SELL'];

export function quantity(value) {
  if (typeof value !== 'string' || !/^0x(?:0|[1-9a-f][0-9a-f]{0,13})$/.test(value))
    throw Error('C_RPC_QUANTITY_INVALID');
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw Error('C_RPC_QUANTITY_INVALID');
  return number;
}

export const hexQuantity = (value) => '0x' + value.toString(16);
export const walletTopic = (wallet) => '0x' + wallet.slice(2).padStart(64, '0');

export function decodeHeader(value, expected) {
  if (!value || !isHash(value.hash) || !isHash(value.parentHash)) throw Error('C_HEADER_INVALID');
  const number = quantity(value.number);
  const timestamp = quantity(value.timestamp);
  if (!timestamp || (expected !== undefined && number !== expected)) throw Error('C_HEADER_INVALID');
  return { number, hash: value.hash, parentHash: value.parentHash, timestamp };
}

function parseLog(log, exchange, marker = false) {
  const topics = log?.topics;
  const count = marker ? 4 : 7;
  if (
    log?.address !== exchange ||
    log.removed === true ||
    !Array.isArray(topics) ||
    topics.length !== (marker ? 3 : 4) ||
    topics[0] !== (marker ? ORDERS_MATCHED : ORDER_FILLED) ||
    !isHash(topics[1]) ||
    !addressTopic(topics[2]) ||
    (!marker && !addressTopic(topics[3])) ||
    typeof log.data !== 'string' ||
    !log.data.startsWith('0x') ||
    log.data.length !== 2 + 64 * count ||
    !/^[0-9a-f]+$/.test(log.data.slice(2))
  )
    throw Error('C_EXCHANGE_LOG_INVALID');

  const [side, token, makerAmount, takerAmount] = log.data
    .slice(2)
    .match(/.{64}/g)
    .map((word) => BigInt('0x' + word));
  if (side > 1n || token === 0n || makerAmount === 0n || takerAmount === 0n)
    throw Error('C_FILL_FIELDS_INVALID');
  const buy = side === 0n;
  return {
    index: quantity(log.logIndex),
    order: topics[1],
    wallet: '0x' + topics[2].slice(-40),
    taker: marker ? null : '0x' + topics[3].slice(-40),
    side: sideNames[Number(side)],
    position: token.toString(),
    makerAssetId: buy ? '0' : token.toString(),
    takerAssetId: buy ? token.toString() : '0',
    shares: buy ? takerAmount : makerAmount,
    cash: buy ? makerAmount : takerAmount
  };
}

function sameLog(a, b) {
  return (
    a.blockHash === b.blockHash &&
    a.blockNumber === b.blockNumber &&
    a.transactionHash === b.transactionHash &&
    a.address === b.address &&
    a.logIndex === b.logIndex &&
    a.data === b.data &&
    JSON.stringify(a.topics) === JSON.stringify(b.topics)
  );
}

const cashString = (amount) =>
  (amount / 1000000n).toString() + '.' + (amount % 1000000n).toString().padStart(6, '0');

// The indexed maker is the order owner, including the taker order's aggregate.
// OrdersMatched describes that aggregate again. It never contributes another fill.
export function receiptActions({
  receipt,
  hash,
  header,
  logHints,
  wallets,
  exchange = EXCHANGE,
  onReject = () => {}
}) {
  if (exchange !== EXCHANGE && !CTF_EXCHANGES.includes(exchange)) throw Error('C_EXCHANGE_NOT_ALLOWED');
  if (
    receipt?.status !== '0x1' ||
    receipt.transactionHash !== hash ||
    receipt.blockHash !== header.hash ||
    quantity(receipt.blockNumber) !== header.number ||
    !Array.isArray(receipt.logs) ||
    receipt.logs.length > 10000
  )
    throw Error('C_RECEIPT_NOT_CANONICAL');
  const index = new Map(receipt.logs.map((log) => [log.logIndex, log]));
  if (
    index.size !== receipt.logs.length ||
    logHints.some((log) => !index.has(log.logIndex) || !sameLog(log, index.get(log.logIndex)))
  )
    throw Error('C_RPC_RECEIPT_INCOMPLETE');

  const actions = new Map();
  const invalidActions = new Set();
  for (const log of receipt.logs) {
    if (
      log?.address !== exchange ||
      log.topics?.[0] !== ORDER_FILLED ||
      !wallets.has('0x' + String(log.topics[2] ?? '').slice(-40))
    )
      continue;
    if (
      log.blockHash !== header.hash ||
      log.transactionHash !== hash ||
      quantity(log.blockNumber) !== header.number
    )
      throw Error('C_RECEIPT_NOT_CANONICAL');
    let fill;
    let role = 'MAKER_FILL';
    try {
      fill = parseLog(log, exchange);
      const next = index.get(hexQuantity(fill.index + 1));
      if (next?.address === exchange && next.topics?.[0] === ORDERS_MATCHED) {
        const marker = parseLog(next, exchange, true);
        if (
          next.blockHash !== log.blockHash ||
          next.transactionHash !== log.transactionHash ||
          marker.order !== fill.order ||
          marker.wallet !== fill.wallet ||
          marker.position !== fill.position ||
          marker.side !== fill.side ||
          marker.shares !== fill.shares ||
          marker.cash !== fill.cash
        )
          throw Error('C_TAKER_AGGREGATE_MISMATCH');
        role = 'TAKER_AGGREGATE';
      }
    } catch (error) {
      if (fill)
        invalidActions.add(
          userActionKey({ wallet: fill.wallet, hash, asset: fill.position, side: fill.side })
        );
      else {
        // A partially decoded fill may contribute to another row in this receipt.
        onReject('C_UNCERTAIN_FILL_RECEIPT');
        return [];
      }
      onReject(error.message);
      continue;
    }
    const key = userActionKey({ wallet: fill.wallet, hash, asset: fill.position, side: fill.side });
    const previous = actions.get(key) ?? { fill, shares: 0n, cash: 0n, roles: new Set() };
    previous.shares += fill.shares;
    previous.cash += fill.cash;
    previous.roles.add(role);
    actions.set(key, previous);
  }
  return [...actions].flatMap(([key, { fill, shares, cash, roles }]) => {
    if (invalidActions.has(key)) return [];
    if (roles.size !== 1 || cash > shares || !Number.isFinite(Number(shares))) {
      onReject('C_FILL_AGGREGATE_AMBIGUOUS');
      return [];
    }
    return [
      {
        key,
        envelope: {
          topic: 'polygon',
          type: 'OrderFilled',
          block_number: header.number,
          block_hash: header.hash,
          payload: {
            proxyWallet: fill.wallet,
            transactionHash: hash,
            asset: fill.position,
            side: fill.side,
            size: cashString(shares),
            price: Number(cash) / Number(shares),
            usdcSize: cashString(cash),
            timestamp: header.timestamp
          }
        }
      }
    ];
  });
}
