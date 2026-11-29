// The actual B controller and authenticated SSH channel, with only the remote
// command invocation and external WebSocket replaced for this local test.
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createRemoteB } from '../snipe-b-receiver/ops/snipe-v3-combined/b-receiver.mjs';
import { openBCaptureStore } from '../snipe-b-receiver/ops/snipe-v3-combined/b-capture-store.mjs';
import { prepareBSSH } from '../snipe-b-receiver/ops/snipe-v3-combined/b-ssh-client.mjs';

const [root, directory, auditDir, ttl] = process.argv.slice(2);
const { scope, fingerprint } = JSON.parse(fs.readFileSync(path.join(root, 'dual-rtds-scope.json')));
const { run_id: runId } = JSON.parse(fs.readFileSync(path.join(root, 'rtds-b-bridge.json')));
const bridgeDir = path.join(root, 'rtds-b-private');
const capture = openBCaptureStore({
  directory,
  runId,
  scopeFingerprint: fingerprint,
  minFreeBytes: 0,
  replayEnabled: true
});
const bridgeProgram = fileURLToPath(new URL('../snipe-v3-combined/bridge-stdio.py', import.meta.url));
const childProgram = String.raw`
import importlib.util, os, sys, types
spec = importlib.util.spec_from_file_location('bridge',sys.argv[1])
bridge = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bridge)
bridge.DIRECTORY = sys.argv[2]
bridge.pwd.getpwnam = lambda _: types.SimpleNamespace(pw_uid=os.geteuid())
if os.path.exists(sys.argv[3]) and bridge.checked_route() == 'rtds-b-ingress-1.sock':
    sys.exit(1)
sys.argv = ['bridge']
sys.exit(bridge.run())
`;

let ws;
let receiver;
class RecordedSocket extends EventTarget {
  constructor() {
    super();
    this.readyState = 1;
    queueMicrotask(() => this.dispatchEvent(new Event('open')));
  }
  frame(envelope) {
    this.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(envelope) }));
  }
  send(data) {
    if (data === 'ping' || data === 'PING') this.dispatchEvent(new MessageEvent('message', { data: 'PONG' }));
    else this.heartbeat();
  }
  heartbeat() {
    this.frame({ topic: 'activity', type: 'trades', payload: {} });
  }
  close() {
    this.readyState = 3;
    this.dispatchEvent(Object.assign(new Event('close'), { code: 1000 }));
  }
}

const ssh = prepareBSSH({
  host: 'fixture.invalid',
  user: 'fixture',
  runId,
  scopeFingerprint: fingerprint,
  key: fs.readFileSync(path.join(bridgeDir, 'bridge.key')),
  identityFile: path.join(directory, 'identity'),
  knownHostsFile: path.join(directory, 'known_hosts'),
  wallets: scope.map((pair) => pair.wallet),
  replay: true,
  getHealth: () => ({
    ...receiver.status().peer,
    journal_ok: receiver.status().channel === 'READY' && receiver.status().capture.failures === 0
  }),
  spawn: (_exe, _args, options) =>
    spawn(
      'python3',
      ['-IB', '-c', childProgram, bridgeProgram, bridgeDir, path.join(auditDir, 'block-slot-1')],
      options
    )
});

receiver = createRemoteB({
  scope,
  ssh,
  capture,
  socketFactory: () => (ws = new RecordedSocket()),
  mono: () => performance.now(),
  continuous: true,
  replayTtlMs: Number(ttl)
});
await receiver.start();
const tick = setInterval(() => {
  ws?.heartbeat();
  receiver.tick();
}, 50);

process.on('message', (packet) => {
  if (packet.kind === 'frame') ws?.frame(packet.envelope);
  if (packet.kind === 'status') process.send({ id: packet.id, value: receiver.status() });
});
process.once('disconnect', () => {
  clearInterval(tick);
  receiver.stop();
  capture.close();
});
