import fs from 'node:fs';
import path from 'node:path';
import { randomUUID } from 'node:crypto';

const { O_RDONLY, O_RDWR, O_CREAT, O_NOFOLLOW, O_NONBLOCK } = fs.constants;

export function privateDirectory(directory) {
  const st = fs.lstatSync(directory);
  if (!st.isDirectory() || st.uid !== process.getuid() || (st.mode & 0o777) !== 0o700)
    throw Error('PRIVATE_DIRECTORY_REQUIRED');
}

function requirePrivateFile(st, maxBytes) {
  if (
    !st.isFile() ||
    st.uid !== process.getuid() ||
    st.nlink !== 1 ||
    (st.mode & 0o777) !== 0o600 ||
    st.size > maxBytes
  )
    throw Error('PRIVATE_FILE_REQUIRED');
  return st;
}

export function checkPrivateFile(file, maxBytes = Infinity) {
  return requirePrivateFile(fs.lstatSync(file), maxBytes);
}

export function readPrivateFile(file, maxBytes) {
  const fd = fs.openSync(file, O_RDONLY | O_NOFOLLOW | O_NONBLOCK);
  try {
    requirePrivateFile(fs.fstatSync(fd), maxBytes);
    const bytes = fs.readFileSync(fd);
    if (bytes.length > maxBytes) throw Error('PRIVATE_FILE_SIZE_LIMIT');
    return bytes;
  } finally {
    fs.closeSync(fd);
  }
}

export function createPrivateFile(file) {
  const fd = fs.openSync(file, O_RDWR | O_CREAT | O_NOFOLLOW | O_NONBLOCK, 0o600);
  try {
    requirePrivateFile(fs.fstatSync(fd), Infinity);
  } finally {
    fs.closeSync(fd);
  }
}

export function writePrivateFile(file, body, durable = false) {
  const temp = file + '.' + randomUUID() + '.tmp';
  const fd = fs.openSync(temp, 'wx', 0o600);
  try {
    try {
      fs.writeFileSync(fd, body);
      if (durable) fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
    fs.renameSync(temp, file);
    if (durable) {
      const directory = fs.openSync(path.dirname(file), 'r');
      try {
        fs.fsyncSync(directory);
      } finally {
        fs.closeSync(directory);
      }
    }
  } finally {
    try {
      fs.unlinkSync(temp);
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
    }
  }
}
