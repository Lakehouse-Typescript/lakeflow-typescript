import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import { link, open, unlink } from 'node:fs/promises';
import { dirname, join, resolve } from 'node:path';
import { identity, type Publication } from './publish.js';
import { CheckpointError, name, requireInput, type Delivery } from './types.js';

function code(error: unknown, expected: string) {
  return error instanceof Error && 'code' in error && error.code === expected;
}

async function matches(path: string, bytes: Buffer): Promise<boolean> {
  const flags = constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK;
  const file = await open(path, flags).catch((error) => {
    if (!code(error, 'ENOENT')) {
      throw error;
    }
  });
  if (!file) {
    return false;
  }
  try {
    const conflict = () => new CheckpointError('CONFLICT', 'Expected the original immutable file at ' + path);
    const info = await file.stat();
    if (!info.isFile() || info.size !== bytes.length) {
      throw conflict();
    }
    const chunk = Buffer.allocUnsafe(Math.min(bytes.length, 64 * 1024));
    let offset = 0;
    while (offset < bytes.length) {
      const { bytesRead } = await file.read(chunk, 0, chunk.length, offset);
      if (!bytesRead || !chunk.subarray(0, bytesRead).equals(bytes.subarray(offset, offset + bytesRead))) {
        throw conflict();
      }
      offset += bytesRead;
    }
    await file.sync();
    return true;
  } finally {
    await file.close();
  }
}

async function install(path: string, bytes: Buffer): Promise<boolean> {
  const temp = join(dirname(path), '.lakecheckpoints-' + randomUUID() + '.part');
  const file = await open(temp, 'wx');
  try {
    try {
      await file.writeFile(bytes);
      await file.sync();
    } finally {
      await file.close();
    }
    // Linking a complete inode is atomic and leaves an existing target intact.
    try {
      await link(temp, path);
      return true;
    } catch (error) {
      if (!code(error, 'EEXIST') || !(await matches(path, bytes))) {
        throw error;
      }
      return false;
    }
  } finally {
    await unlink(temp);
  }
}

/** Publish immutable bytes at a stable path on a local filesystem with hard links and directory sync. */
export async function publishFile(
  filename: string,
  delivery: Delivery,
  data: string | Uint8Array,
): Promise<Publication> {
  const { receipt } = identity(delivery);
  name(filename, 'File path');
  requireInput(typeof data === 'string' || data instanceof Uint8Array, 'Provide UTF-8 text or bytes');
  const path = resolve(filename);
  const bytes = typeof data === 'string' ? Buffer.from(data, 'utf8') : Buffer.from(data);
  const directory = await open(dirname(path), 'r');
  try {
    const written = !(await matches(path, bytes)) && (await install(path, bytes));
    // A retry may arrive after link() but before the original writer synced the directory.
    await directory.sync();
    return { receipt, written };
  } finally {
    await directory.close();
  }
}
