import fs from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { createFastBridgeOwner } from '../snipe-v3-combined/fast-bridge-owner.mjs';
import { bridgeSocketPath, startFastBridge } from '../snipe-v3-combined/fast-bridge-server.mjs';
import { privateDirectory, readPrivateFile } from '../snipe-v3-combined/private-files.mjs';
import { createBBridgeProducer } from '../snipe-v3-readiness/b-bridge.mjs';
import { createBRelay } from '../snipe-v3-readiness/bridge-stream.mjs';
import { isHash } from './fills.mjs';

const bridgeDirectory = (root) => path.join(root, 'polygon-c-private');
const socketPath = (root) => bridgeSocketPath(bridgeDirectory(root), null, 'C');

export function startPolygonBridge({ root, config, isReady, activeWallets, dispatch, onState }) {
  if (config.mode !== 'live' || !isReady()) throw Error('C_LIVE_BRIDGE_NOT_READY');
  const directory = bridgeDirectory(root);
  privateDirectory(directory);
  // Called only by the process owning the exclusive FAST writer lock.
  try {
    const file = socketPath(root);
    const stat = fs.lstatSync(file);
    if (!stat.isSocket() || stat.uid !== process.getuid() || (stat.mode & 0o777) !== 0o600)
      throw Error('C_SOCKET_INVALID');
    fs.unlinkSync(file);
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  const scope = new Set(config.wallets);
  const owner = createFastBridgeOwner({
    source: 'C',
    scopeFingerprint: config.fingerprint,
    isReady,
    dispatch(envelope) {
      if (
        envelope?.topic !== 'polygon' ||
        envelope.type !== 'OrderFilled' ||
        !Number.isSafeInteger(envelope.block_number) ||
        envelope.block_number <= config.block ||
        !isHash(envelope.block_hash) ||
        !scope.has(envelope.payload?.proxyWallet)
      )
        return [];
      return dispatch(envelope);
    }
  });
  return startFastBridge({
    directory,
    source: 'C',
    runId: config.runId,
    scopeFingerprint: config.fingerprint,
    keyPath: path.join(directory, 'bridge.key'),
    owner,
    onState,
    getWallets: () => activeWallets().filter((wallet) => scope.has(wallet))
  });
}

export function connectPolygonBridge({ root, config }) {
  if (config.mode !== 'live' || !path.isAbsolute(root)) throw Error('C_LIVE_BRIDGE_NOT_READY');
  const dir = bridgeDirectory(root);
  let channel = null;
  let closed = false;
  function connect() {
    privateDirectory(root);
    privateDirectory(dir);
    const socket = socketPath(root);
    const st = fs.lstatSync(socket);
    if (!st.isSocket() || (st.mode & 0o777) !== 0o600 || st.uid !== process.getuid())
      throw Error('C_SOCKET_INVALID');
    const key = readPrivateFile(path.join(dir, 'bridge.key'), 32);
    let producer;
    try {
      producer = createBBridgeProducer({
        source: 'C',
        runId: config.runId,
        scopeFingerprint: config.fingerprint,
        key
      });
    } finally {
      key.fill(0);
    }
    const next = { scopeReady: false };
    next.relay = createBRelay({
      stream: net.createConnection(socket),
      producer,
      wallets: config.wallets,
      maxQueue: 1,
      onScope: () => {
        next.scopeReady = true;
      }
    });
    return next;
  }
  return {
    async submit(envelope) {
      if (closed) throw Error('C_BRIDGE_CLOSED');
      if (!channel || channel.relay.status().state === 'CLOSED') {
        try {
          channel = connect();
        } catch {
          throw Error('C_BRIDGE_UNAVAILABLE');
        }
      }
      const opened = channel;
      const deadline = performance.now() + 2000;
      while (
        !closed &&
        !opened.scopeReady &&
        opened.relay.status().state !== 'CLOSED' &&
        performance.now() < deadline
      )
        await delay(10);
      if (closed || !opened.scopeReady || opened.relay.status().state !== 'READY') {
        opened.relay.close();
        throw Error('C_BRIDGE_UNAVAILABLE');
      }
      const ack = await opened.relay.enqueue(envelope);
      if (ack.status === 'REJECTED' && ack.reason === 'OUTSIDE_FROZEN_SCOPE') return 'REJECTED';
      if (!ack.ready || !ack.owner_status) throw Error('C_QUEUE_ACK_UNCERTAIN');
      return ack.owner_status;
    },
    close() {
      closed = true;
      channel?.relay.close();
    }
  };
}
