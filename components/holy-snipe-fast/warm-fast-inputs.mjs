import path from 'node:path';
import net from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { RtdsPeer } from '../snipe-rtds-resilient/connection.mjs';
import { BufferedRtdsSocket } from '../snipe-rtds-resilient/buffered-socket.mjs';
import { startFastBridge, bridgeSocketPath } from '../snipe-v3-combined/fast-bridge-server.mjs';
import { readPrivateFile } from '../snipe-v3-combined/private-files.mjs';
import { createBBridgeProducer } from '../snipe-v3-readiness/b-bridge.mjs';
import { createBRelay } from '../snipe-v3-readiness/bridge-stream.mjs';
import { canonicalTrade, normalizeAddress } from './identity.mjs';

export function createFastA({ onActivity, onOpen }) {
  let baseline = 0;
  return new RtdsPeer({
    source: 'A',
    continuous: true,
    mono: () => performance.now(),
    wall: Date.now,
    staleAfterMs: 8000,
    socketFactory: (url) => {
      baseline = Date.now();
      return new BufferedRtdsSocket(url, {
        onDiagnostic: (row) => console.error(JSON.stringify({ rtds_A_buffer: row }))
      });
    },
    sink: (row) => console.log(JSON.stringify({ rtds_lifecycle: row })),
    onOpen: (context) => onOpen(context, baseline),
    onActivity: (envelope, context, raw) => onActivity(envelope, context, raw, baseline)
  });
}

export function readyA(peer) {
  const health = peer?.health();
  return health?.phase === 'OPEN' && health.data_plane === 'APPLICATION_DATA_ALIVE';
}

export async function waitUntil(check, deadline, interval = 50) {
  const monoDeadline = performance.now() + Math.max(0, deadline - Date.now());
  while (performance.now() < monoDeadline && Date.now() < deadline) {
    const value = check();
    if (value) return value;
    await delay(interval);
  }
  return null;
}

export function stageA() {
  const MAX_BYTES = 2 * 1024 ** 2;
  const MAX_FRAMES = 512;
  let entries = [];
  let bytes = 0;
  let failed = false;
  return {
    add(frame, wallets) {
      const [envelope, context, raw, baseline] = frame;
      const wallet = normalizeAddress(envelope.payload.proxyWallet);
      if (
        !wallets.has(wallet) ||
        !canonicalTrade(envelope.payload, wallet, baseline - 2000, context.received_wall_ms)
      )
        return;
      bytes += Buffer.byteLength(raw);
      if (failed || entries.length === MAX_FRAMES || bytes > MAX_BYTES) {
        if (!failed) console.error('FAST_HANDOFF_A_STAGE_FULL');
        failed = true;
        throw Error('FAST_HANDOFF_A_STAGE_FULL');
      }
      entries.push(frame);
    },
    ok: () => !failed,
    flush(receive) {
      const pending = entries;
      entries = [];
      bytes = 0;
      failed = false;
      for (const frame of pending) receive(...frame);
    }
  };
}

export function createFastEndpoint({ root, slot, cfg, scopeFingerprint, replayTtlMs, getWallets, onState }) {
  const directory = path.join(root, 'rtds-b-private');
  const keyPath = path.join(directory, 'bridge.key');
  let owner = null;
  let probing = false;
  const bridge = startFastBridge({
    directory,
    keyPath,
    slot,
    runId: cfg.run_id,
    scopeFingerprint,
    replayTtlMs,
    getWallets,
    healthEnabled: true,
    onState,
    owner: {
      openSource(source) {
        if (probing) return { status: 'CONNECTED', scope_fingerprint: scopeFingerprint, probe: true };
        if (!owner) throw Error('FAST_HANDOFF_STANDBY');
        return owner.openSource(source);
      },
      submit(packet) {
        if (packet.probe === true || !owner) throw Error('FAST_HANDOFF_STANDBY');
        return owner.submit(packet);
      },
      disconnectSource(session) {
        if (!session.probe) owner?.disconnectSource(session);
      }
    }
  });
  async function proveScope(expected) {
    await bridge.ready;
    const key = readPrivateFile(keyPath, 32);
    let verified;
    probing = true;
    const producer = createBBridgeProducer({ runId: cfg.run_id, scopeFingerprint, key, replay: true });
    key.fill(0);
    const relay = createBRelay({
      stream: net.createConnection(bridgeSocketPath(directory, slot)),
      producer,
      wallets: expected,
      getHealth: () => ({ phase: 'PREPARED', generation: 0, activity_frames: 0, journal_ok: false }),
      onScope: (values) => {
        verified = values;
      }
    });
    try {
      if (
        !(await waitUntil(
          () => verified && relay.status().replay_ttl_ms === replayTtlMs,
          Date.now() + 2000
        )) ||
        JSON.stringify([...verified].sort()) !== JSON.stringify([...expected].sort())
      )
        throw Error('FAST_HANDOFF_B_SCOPE_PROBE_FAILED');
    } finally {
      relay.close();
      bridge.closeChannel();
      probing = false;
    }
  }
  return {
    bridge,
    proveScope,
    setOwner: (value) => {
      owner = value;
    }
  };
}
