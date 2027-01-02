import { fork } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readFile, rm, symlink } from 'node:fs/promises';
import { loadavg, tmpdir } from 'node:os';
import { join } from 'node:path';
import { parseArgs } from 'node:util';
import { catalog, repoFor } from './catalog.mjs';

export function options(args) {
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      benchmark: { type: 'boolean' },
      built: { type: 'boolean' },
      list: { type: 'boolean' },
      help: { type: 'boolean' },
      sizes: { type: 'string' },
      samples: { type: 'string' },
      'timeout-ms': { type: 'string' },
    },
  });
  const names = positionals.length ? positionals : Object.keys(catalog);
  for (const name of names) {
    if (!Object.hasOwn(catalog, name)) {
      throw new Error(`Unknown pipeline "${name}". Use --list.`);
    }
  }
  function positive(raw, name, min = 1, max = Number.MAX_SAFE_INTEGER) {
    if (!/^\d+$/.test(raw) || Number(raw) < min || Number(raw) > max) {
      throw new Error(`${name} must be an integer from ${min} to ${max}`);
    }
    return Number(raw);
  }
  const sizes = (values.sizes ?? (values.benchmark ? '1000,10000,100000' : '1000'))
    .split(',')
    .map((value) => positive(value, 'size', 32));
  return {
    names: [...new Set(names)],
    sizes: [...new Set(sizes)],
    samples: positive(values.samples ?? (values.benchmark ? '3' : '1'), 'samples'),
    timeoutMs: positive(values['timeout-ms'] ?? '120000', 'timeout-ms', 1, 2147483647),
    help: values.help,
    list: values.list,
    built: values.built,
  };
}

// Keep all samples serial. Rotate the starting pipeline to distribute order effects.
export function* schedule({ names, sizes, samples }) {
  for (let sample = 1; sample <= samples; sample++) {
    for (const size of sample % 2 ? sizes : sizes.toReversed()) {
      for (let i = 0; i < names.length; i++) {
        yield { name: names[(i + sample - 1) % names.length], size, sample };
      }
    }
  }
}

export async function linkPackages(dir, packages) {
  const modules = join(dir, 'node_modules');
  await mkdir(modules);
  for (const name of packages) {
    const repo = repoFor(name);
    const manifest = JSON.parse(await readFile(join(repo, 'package.json'), 'utf8'));
    if (manifest.name !== name) {
      throw new Error(`Expected ${name} in ${repo}, found ${manifest.name}`);
    }
    await symlink(repo, join(modules, name), 'junction');
  }
}

export function execute(file, size, dir, timeoutMs) {
  return new Promise((resolve, reject) => {
    const child = fork(join(import.meta.dirname, 'worker.mjs'), [file, String(size)], {
      cwd: dir,
      silent: true,
      execArgv: [],
      env: { ...process.env, TMPDIR: dir },
    });
    let message,
      timedOut = false,
      log = '';
    const timer = setTimeout(() => {
      timedOut = true;
      child.kill('SIGKILL');
    }, timeoutMs);
    const onData = (chunk) => {
      log = (log + chunk).slice(-4000);
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', onData);
    child.on('message', (result) => {
      message = result;
    });
    child.once('error', reject);
    child.once('close', (code, signal) => {
      clearTimeout(timer);
      if (timedOut) {
        resolve({ ok: false, phase: 'timeout', error: `Exceeded ${timeoutMs} ms`, log });
      } else if (message?.ok === false) {
        resolve({ ...message, log });
      } else if (code !== 0 || message?.ok !== true) {
        resolve({
          ok: false,
          phase: 'worker',
          error: `Exited with ${signal ?? code} without successful completion`,
          log,
        });
      } else {
        resolve(message);
      }
    });
  });
}

export async function sampleOnce(job, timeoutMs) {
  const dir = await mkdtemp(join(tmpdir(), 'pipeline-'));
  try {
    const file = join(dir, job.name + '.mjs');
    await linkPackages(dir, catalog[job.name].packages);
    await copyFile(join(import.meta.dirname, job.name + '.mjs'), file);
    const load = loadavg();
    return { ...job, load, ...(await execute(file, job.size, dir, timeoutMs)) };
  } catch (error) {
    return { ...job, ok: false, phase: 'setup', error: String(error.message ?? error) };
  } finally {
    await rm(dir, { recursive: true, force: true, maxRetries: 3 });
  }
}
