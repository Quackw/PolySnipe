// Optional Unix endpoint. Import is inert; start only with explicit enablement.
// SSH forced-command access terminates at a fixed private socket.
import fs from 'node:fs';
import path from 'node:path';
import net from 'node:net';
import { privateDirectory, readPrivateFile } from './private-files.mjs';
import { createBBridgeReceiver } from '../snipe-v3-readiness/b-bridge.mjs';
import { serveBChannel } from '../snipe-v3-readiness/bridge-stream.mjs';
export function startFastBridge({
  directory,
  keyPath,
  runId,
  scopeFingerprint,
  owner,
  onState = () => {},
  getWallets = null,
  healthEnabled = false,
  replayTtlMs = 0,
  source = 'B',
  slot = null
}) {
  if (
    typeof directory !== 'string' ||
    !path.isAbsolute(directory) ||
    typeof keyPath !== 'string' ||
    !path.isAbsolute(keyPath) ||
    path.dirname(keyPath) !== directory ||
    path.basename(keyPath) !== 'bridge.key'
  )
    throw Error('BRIDGE_PATH_INVALID');
  privateDirectory(directory);
  const socketPath = bridgeSocketPath(directory, slot, source);
  try {
    fs.lstatSync(socketPath);
    throw Error('BRIDGE_SOCKET_ALREADY_EXISTS');
  } catch (error) {
    if (error.code !== 'ENOENT') throw error;
  }
  const key = readPrivateFile(keyPath, 32);
  let channel = null,
    closed = false,
    ownInode = null;
  const receiver = createBBridgeReceiver({ runId, scopeFingerprint, key, owner, replayTtlMs, source });
  key.fill(0);
  const state = (value) => onState(source + '_' + value);
  const server = net.createServer((socket) => {
    if (closed || channel) {
      socket.destroy();
      return;
    }
    channel = serveBChannel({
      stream: socket,
      receiver,
      getWallets,
      healthEnabled,
      onState: (value) => state(value === 'READY' ? 'AUTHENTICATED' : 'CHANNEL_CLOSED')
    });
    socket.once('close', () => {
      channel = null;
      state('DISCONNECTED');
    });
    state('CHANNEL_ACCEPTED');
  });
  server.on('error', () => state('CHANNEL_ERROR'));
  const ready = new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(socketPath, () => {
      try {
        fs.chmodSync(socketPath, 0o600);
        const st = fs.lstatSync(socketPath);
        if (!st.isSocket() || st.uid !== process.getuid()) throw Error('BRIDGE_SOCKET_INVALID');
        ownInode = st.ino;
        server.removeListener('error', reject);
        state('CHANNEL_READY');
        resolve();
      } catch (e) {
        server.close();
        reject(e);
      }
    });
  });
  function close() {
    if (closed) return;
    closed = true;
    channel?.close();
    receiver.close();
    server.close();
    try {
      const st = fs.lstatSync(socketPath);
      if (st.isSocket() && st.ino === ownInode && st.uid === process.getuid()) fs.unlinkSync(socketPath);
    } catch (e) {
      if (e.code !== 'ENOENT') throw e;
    }
    state('CHANNEL_STOPPED');
  }
  return Object.freeze({
    ready,
    close,
    closeChannel: () => channel?.close(),
    status: () => channel?.status() ?? { state: 'CLOSED' },
    syncScope: (wallets) => channel?.syncScope(wallets) ?? false,
    health: () => channel?.status().peer_health ?? { state: 'UNKNOWN', reason: source + '_NOT_CONNECTED' }
  });
}

export function bridgeSocketPath(directory, slot, source = 'B') {
  if (source === 'C' && slot === null) return path.join(directory, 'polygon-c-ingress.sock');
  if (source !== 'B' || ![null, '0', '1'].includes(slot)) throw Error('BRIDGE_SLOT_INVALID');
  return path.join(directory, slot === null ? 'rtds-b-ingress.sock' : `rtds-b-ingress-${slot}.sock`);
}
