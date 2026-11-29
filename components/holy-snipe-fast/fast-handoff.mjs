import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import {
  createPrivateFile,
  privateDirectory,
  readPrivateFile,
  writePrivateFile
} from '../snipe-v3-combined/private-files.mjs';

const slots = ['0', '1'];
const readyAgeMs = 2000;
const requestMs = 35_000;

function readJson(file) {
  try {
    return JSON.parse(readPrivateFile(file, 4096));
  } catch (error) {
    if (error.code === 'ENOENT') return null;
    throw error;
  }
}

function paths(root) {
  return {
    owner: path.join(root, 'fast-owner.json'),
    request: path.join(root, 'fast-handoff-request.json'),
    route: path.join(root, 'rtds-b-private', 'rtds-b-route'),
    ready: (slot) => path.join(root, `fast-standby-${slot}.json`)
  };
}

function writeJson(file, value, durable = false) {
  writePrivateFile(file, JSON.stringify(value) + '\n', durable);
}

// An exclusive transaction on a separate file has no expiry. The OS relinquishes
// it on process death. Never unlink these files, including on restart or rollback.
function openLock(Database, file) {
  createPrivateFile(file);
  const db = new Database(file, { timeout: 0, fileMustExist: true });
  return {
    take() {
      try {
        db.exec('BEGIN EXCLUSIVE');
        return true;
      } catch (error) {
        if (error.code === 'SQLITE_BUSY') return false;
        throw error;
      }
    },
    held: () => db.inTransaction,
    release: () => db.exec('ROLLBACK'),
    close: () => db.close()
  };
}

export function openFastHandoff({ root, Database, slot = null }) {
  if (slot !== null && !slots.includes(slot)) throw Error('FAST_HANDOFF_SLOT_INVALID');
  const files = paths(root);
  const generation = randomUUID();
  const readOwner = () => readJson(files.owner);
  const readRequest = () => readJson(files.request);
  const readReady = (target) => {
    if (!slots.includes(target)) throw Error('FAST_HANDOFF_SLOT_INVALID');
    const ready = readJson(files.ready(target));
    const age = ready && Date.now() - ready.at_ms;
    return ready?.phase === 'READY_FOR_HANDOFF' && age >= 0 && age <= readyAgeMs ? ready : null;
  };
  function route() {
    try {
      const value = readPrivateFile(files.route, 2).toString();
      if (value !== '0\n' && value !== '1\n') throw Error('FAST_HANDOFF_ROUTE_INVALID');
      return value.trim();
    } catch (error) {
      if (error.code === 'ENOENT') return null;
      throw error;
    }
  }
  if (slot !== null) privateDirectory(path.dirname(files.route));
  const slotLock = slot === null ? null : openLock(Database, path.join(root, `fast-slot-${slot}.sqlite`));
  if (slotLock && !slotLock.take()) {
    slotLock.close();
    throw Error('FAST_HANDOFF_SLOT_BUSY');
  }
  const writer = openLock(Database, path.join(root, 'fast-writer.sqlite'));
  let committedSlot = null;
  function writeOwner(phase, extra = {}, durable = true) {
    if (!writer.held()) throw Error('FAST_WRITER_NOT_OWNED');
    if (phase === 'ACTIVE') committedSlot = slot;
    writeJson(
      files.owner,
      { generation, slot, committed_slot: committedSlot, phase, at_ms: Date.now(), ...extra },
      durable
    );
  }
  function take(eligible) {
    if (!writer.take()) return null;
    try {
      const previous = readOwner();
      if (eligible(previous, route())) {
        committedSlot = previous?.committed_slot ?? null;
        writeOwner('STARTING');
        return { clean: ['RELEASED', 'STOPPED', 'ABORTED'].includes(previous?.phase) };
      }
    } catch (error) {
      writer.release();
      throw error;
    }
    writer.release();
    return null;
  }
  function publishRoute() {
    if (!writer.held() || slot === null) throw Error('FAST_WRITER_NOT_OWNED');
    writePrivateFile(files.route, slot + '\n', true);
  }
  function publishReady(signature) {
    writeJson(files.ready(slot), {
      phase: signature ? 'READY_FOR_HANDOFF' : 'WAITING',
      slot,
      generation,
      signature,
      at_ms: Date.now()
    });
  }
  function release(phase, extra) {
    writeOwner(phase, extra);
    writer.release();
  }
  return {
    slot,
    generation,
    route,
    take,
    readOwner,
    readRequest,
    readReady,
    publishReady,
    publishRoute,
    writeOwner,
    release,
    held: writer.held,
    close() {
      writer.close();
      slotLock?.close();
    }
  };
}

export function requestIsLive(request, now = Date.now()) {
  return (
    request &&
    slots.includes(request.to_slot) &&
    Number.isSafeInteger(request.deadline_ms) &&
    request.deadline_ms > now &&
    request.deadline_ms <= now + requestMs
  );
}

function requestPromotion(root, target) {
  if (!path.isAbsolute(root) || !slots.includes(target)) throw Error('FAST_HANDOFF_COMMAND_INVALID');
  privateDirectory(root);
  const Database = createRequire(import.meta.url)('better-sqlite3');
  const command = openLock(Database, path.join(root, 'fast-command.sqlite'));
  if (!command.take()) {
    command.close();
    throw Error('FAST_HANDOFF_COMMAND_BUSY');
  }
  try {
    const files = paths(root);
    if (requestIsLive(readJson(files.request))) throw Error('FAST_HANDOFF_REQUEST_IN_PROGRESS');
    const owner = readJson(files.owner);
    const candidate = readJson(files.ready(target));
    const now = Date.now();
    if (
      owner?.phase !== 'ACTIVE' ||
      !owner.bridge_ok ||
      !slots.includes(owner.slot) ||
      owner.slot === target ||
      now - owner.at_ms < 0 ||
      now - owner.at_ms > readyAgeMs ||
      candidate?.phase !== 'READY_FOR_HANDOFF' ||
      candidate.slot !== target ||
      candidate.signature !== owner.signature ||
      now - candidate.at_ms < 0 ||
      now - candidate.at_ms > readyAgeMs
    )
      throw Error('FAST_HANDOFF_NOT_READY');
    writeJson(
      files.request,
      {
        from: owner.generation,
        to: candidate.generation,
        to_slot: target,
        signature: candidate.signature,
        deadline_ms: now + requestMs
      },
      true
    );
  } finally {
    command.close();
  }
}

if (process.argv[1] && pathToFileURL(process.argv[1]).href === import.meta.url) {
  try {
    if (process.argv.length !== 4 || process.argv[2] !== 'promote')
      throw Error('FAST_HANDOFF_COMMAND_INVALID');
    requestPromotion(process.env.POLYSNIPE_FAST_STATE_DIR ?? '', process.argv[3]);
    console.log('FAST_HANDOFF_REQUESTED');
  } catch (error) {
    console.error(/^[A-Z_]+$/.test(error.message) ? error.message : 'FAST_HANDOFF_COMMAND_FAILED');
    process.exitCode = 1;
  }
}
