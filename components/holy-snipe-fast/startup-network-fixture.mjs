import fs from 'node:fs';
import path from 'node:path';
import http from 'node:http';
import https from 'node:https';
import net from 'node:net';
import tls from 'node:tls';
import threads from 'node:worker_threads';
import { syncBuiltinESMExports } from 'node:module';
import { Readable, Writable } from 'node:stream';
import { fileURLToPath } from 'node:url';

function unexpectedNetwork() {
  console.error('UNEXPECTED_NETWORK_IN_FAST_STARTUP_FIXTURE');
  throw Error('UNEXPECTED_NETWORK_IN_FAST_STARTUP_FIXTURE');
}

const localConnect = net.Socket.prototype.connect;
net.Socket.prototype.connect = function (...args) {
  const options = Array.isArray(args[0]) ? args[0][0] : args[0];
  const pathname = typeof options === 'string' ? options : options?.path;
  const dir = process.env.POLYSNIPE_FAST_STATE_DIR;
  if (
    process.env.FAST_FIXTURE_AUDIT_DIR &&
    dir &&
    (['0', '1'].some(
      (slot) => pathname === path.join(dir, 'rtds-b-private', `rtds-b-ingress-${slot}.sock`)
    ) ||
      pathname === path.join(dir, 'polygon-c-private', 'polygon-c-ingress.sock'))
  )
    return localConnect.apply(this, args);
  return unexpectedNetwork();
};
tls.connect = unexpectedNetwork;
http.request = unexpectedNetwork;
globalThis.fetch = unexpectedNetwork;

const auditDir = process.env.FAST_FIXTURE_AUDIT_DIR;
const hold = (name) => auditDir && fs.existsSync(path.join(auditDir, name));
const audit = (kind, details) => {
  if (auditDir)
    fs.appendFileSync(
      path.join(auditDir, 'telegram.jsonl'),
      JSON.stringify({
        kind,
        pid: process.pid,
        slot: process.env.POLYSNIPE_FAST_HANDOFF_SLOT,
        ...details
      }) + '\n'
    );
};
const telegram = {
  getMe: { id: 1000, is_bot: true, first_name: 'Fixture', username: 'fixture_bot' },
  getWebhookInfo: { url: '', pending_update_count: 0 },
  deleteWebhook: true,
  getUpdates: [],
  sendMessage: null
};

let pollingSeen = false;
let messageId = 0;
https.request = (resource, options, onResponse) => {
  const route = resource instanceof URL ? resource.pathname : resource.path;
  const method = /^\/botfixture\/([a-zA-Z]+)$/.exec(route)?.[1];
  if (resource.hostname !== 'api.telegram.org' || !Object.hasOwn(telegram, method)) unexpectedNetwork();

  let body = '';
  let settled = false;
  let logged = false;
  const finishAudit = () => {
    if (!settled && logged) {
      settled = true;
      audit(method === 'getUpdates' ? 'POLL_END' : 'SEND_END');
    }
  };
  const request = new Writable({
    autoDestroy: false,
    write(data, _encoding, done) {
      body += String(data);
      done();
    }
  });
  request.abort = () => request.destroy();
  request.once('close', finishAudit);
  if (typeof onResponse === 'function') request.once('response', onResponse);
  request.once('finish', () => {
    const respond = () => {
      if (request.destroyed) return;
      if (method === 'sendMessage' && hold('hold-send')) {
        setTimeout(respond, 25);
        return;
      }
      const result =
        method === 'sendMessage'
          ? { message_id: ++messageId, chat: { id: Number(JSON.parse(body).chat_id) } }
          : telegram[method];
      const confirmed = method !== 'sendMessage' || !hold('unknown-send');
      const data = Buffer.from(JSON.stringify(confirmed ? { ok: true, result } : { ok: false }));
      const response = Readable.from([data]);
      response.statusCode = 200;
      response.headers = { 'content-type': 'application/json', 'content-length': String(data.length) };
      finishAudit();
      request.emit('response', response);
    };
    if (method === 'getUpdates') {
      if (!pollingSeen) console.log('FIXTURE_TELEGRAM_GET_UPDATES');
      pollingSeen = true;
      logged = true;
      audit('POLL_START');
      setTimeout(respond, 50);
    } else {
      if (method === 'sendMessage') {
        logged = true;
        audit('SEND_START', { text: JSON.parse(body).text });
      }
      respond();
    }
  });
  return request;
};

globalThis.WebSocket = class FixtureSocket extends EventTarget {
  constructor(url) {
    super();
    if (url !== 'wss://ws-live-data.polymarket.com/') unexpectedNetwork();
    queueMicrotask(() => this.dispatchEvent(new Event('open')));
  }

  frame(value) {
    this.dispatchEvent(new MessageEvent('message', { data: JSON.stringify(value) }));
  }

  send(data) {
    if (data === 'PING' || data === 'ping') {
      this.dispatchEvent(new MessageEvent('message', { data: 'PONG' }));
    } else if (JSON.parse(data).action === 'subscribe') {
      const activity = { topic: 'activity', type: 'trades', payload: {} };
      this.frame(activity);
      const file = process.env.FAST_FIXTURE_A_INPUT;
      if (file) {
        let seen = fs.readFileSync(file, 'utf8').trim().split('\n').filter(Boolean).length;
        this.timer = setInterval(() => {
          this.frame(activity);
          const rows = fs.readFileSync(file, 'utf8').trim().split('\n').filter(Boolean);
          for (const row of rows.slice(seen)) this.frame(JSON.parse(row));
          seen = rows.length;
        }, 100);
      }
    }
  }

  close() {
    clearInterval(this.timer);
    this.dispatchEvent(Object.assign(new Event('close'), { code: 1000, reason: '' }));
  }
};

if (threads.isMainThread) {
  const RealWorker = threads.Worker;
  const preload = fileURLToPath(import.meta.url);
  // FAST starts the real RTDS worker with an empty execArgv.
  threads.Worker = class OfflineWorker extends RealWorker {
    constructor(filename, options) {
      super(filename, {
        ...options,
        env: { FAST_FIXTURE_A_INPUT: process.env.FAST_FIXTURE_A_INPUT ?? '' },
        execArgv: ['--import', preload]
      });
    }
  };
}
syncBuiltinESMExports();
