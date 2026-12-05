import { createHash } from 'node:crypto';
import path from 'node:path';
import { privateDirectory, readPrivateFile } from '../snipe-v3-combined/private-files.mjs';
import { isAddress, isHash } from './fills.mjs';

export function validateActivation(value) {
  const {
    version,
    mode,
    run_id,
    activation_block,
    activation_hash,
    wallets,
    confirmations,
    window,
    lag_blocks,
    ctf_controls = false
  } = value ?? {};
  const integer = (n, min, max) => Number.isSafeInteger(n) && n >= min && n <= max;
  if (
    version !== 1 ||
    !['live', 'shadow'].includes(mode) ||
    !/^polygon-c-[a-z0-9-]{8,60}$/.test(run_id ?? '') ||
    !integer(activation_block, 1, Number.MAX_SAFE_INTEGER) ||
    !isHash(activation_hash) ||
    !Array.isArray(wallets) ||
    !integer(wallets.length, 1, 256) ||
    !wallets.every(isAddress) ||
    new Set(wallets).size !== wallets.length ||
    !integer(confirmations, 0, 64) ||
    !integer(window, 1, 32) ||
    !integer(lag_blocks, 2, 2048) ||
    typeof ctf_controls !== 'boolean' ||
    (ctf_controls && mode !== 'shadow')
  )
    throw Error('C_ACTIVATION_INVALID');
  const config = {
    version,
    mode,
    run_id,
    activation_block,
    activation_hash,
    wallets: [...wallets].sort(),
    confirmations,
    window,
    lag_blocks,
    ctf_controls
  };
  const fingerprint = createHash('sha256').update(JSON.stringify(config)).digest('hex');
  return {
    record: config,
    fingerprint,
    runId: run_id,
    mode,
    block: activation_block,
    blockHash: activation_hash,
    wallets: config.wallets,
    confirmations,
    window,
    lagBlocks: lag_blocks,
    ctfControls: ctf_controls
  };
}

export function readActivationFile(directory) {
  if (!path.isAbsolute(directory)) throw Error('C_PRIVATE_STATE_PATH_REQUIRED');
  privateDirectory(directory);
  return validateActivation(JSON.parse(readPrivateFile(path.join(directory, 'activation.json'), 32768)));
}
