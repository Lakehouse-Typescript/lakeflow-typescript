import { execFile, execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  copyFileSync,
  existsSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { promisify } from 'node:util';
import { catalog, repoFor } from './catalog.mjs';

// Include the local engines reached through public adapters in these pipelines.
export const engines = { revenue: 'datafusion-typescript', mirror: 'spark-sql', replay: 'datasketches' };

function snapshot(root, name) {
  const cwd = repoFor(name);
  const dest = join(root, name);
  const git = (...args) => execFileSync('git', args, { cwd, encoding: 'utf8', maxBuffer: 32 << 20 });
  const head = git('rev-parse', 'HEAD').trim();
  const dirty = git('status', '--porcelain').length > 0;
  const hash = createHash('sha256');
  const files = git('ls-files', '-co', '--exclude-standard', '-z').split('\0').filter(Boolean);
  for (const file of files.sort()) {
    const from = join(cwd, file);
    const to = join(dest, file);
    const stat = lstatSync(from, { throwIfNoEntry: false });
    if (!stat) {
      continue;
    } // Tracked deletion in the working tree.
    if (!stat.isFile()) {
      throw new Error(`Expected a regular file at ${from}`);
    }
    mkdirSync(dirname(to), { recursive: true });
    copyFileSync(from, to);
    const data = readFileSync(to);
    hash.update(file + '\0' + data.length + '\0').update(data);
  }
  const pkg = JSON.parse(readFileSync(join(dest, 'package.json'), 'utf8'));
  if (pkg.name !== name) {
    throw new Error(`Expected ${name} in ${cwd}`);
  }
  mkdirSync(join(dest, 'node_modules'));
  const installed = join(cwd, 'node_modules');
  for (const dep of existsSync(installed) ? readdirSync(installed) : []) {
    if (dep.startsWith('.') && dep !== '.bin') {
      continue;
    }
    symlinkSync(join(installed, dep), join(dest, 'node_modules', dep), 'junction');
  }
  return { version: pkg.version, head, dirty, sha256: hash.digest('hex') };
}

export async function build(names, root) {
  if (process.env.PIPELINE_BUILDS) {
    throw new Error('Unset PIPELINE_BUILDS to build from the workspace');
  }
  for (const name of names) {
    if (!Object.hasOwn(catalog, name)) {
      throw new Error(`Unknown pipeline "${name}"`);
    }
  }
  const packages = [
    ...new Set(
      names.flatMap((name) => [...catalog[name].packages, ...(engines[name] ? [engines[name]] : [])]),
    ),
  ];
  const result = { created: new Date().toISOString(), packages: {} };
  for (const name of packages) {
    try {
      result.packages[name] = snapshot(root, name);
    } catch (error) {
      result.packages[name] = { error: error.message };
      console.error('Snapshot failed', name, error.message);
    }
  }
  const queue = packages.filter((name) => !result.packages[name].error);
  async function compile() {
    while (queue.length) {
      const name = queue.shift();
      const cwd = join(root, name);
      const script = name === 'airflow-typescript' ? 'build:core' : 'build';
      try {
        await promisify(execFile)('npm', ['run', script], { cwd, timeout: 300000, maxBuffer: 8 << 20 });
        console.log('Built', name, result.packages[name].dirty ? '(dirty)' : '');
      } catch (error) {
        const log = [error.message, error.stdout, error.stderr].join('\n');
        writeFileSync(join(root, name + '.log'), log);
        result.packages[name].error = log.slice(-3000);
        console.error('Build failed', name, log.slice(-600));
      }
    }
  }
  await Promise.all(Array.from({ length: 3 }, compile));
  // Compile with each project's installed development dependencies, then use the
  // same fresh build everywhere a selected package depends on another one.
  for (const name of packages) {
    if (result.packages[name].error) {
      continue;
    }
    const modules = join(root, name, 'node_modules');
    for (const other of packages) {
      const link = join(modules, other);
      if (!existsSync(link)) {
        continue;
      }
      if (!lstatSync(link).isSymbolicLink()) {
        throw new Error(`Expected a link at ${link}`);
      }
      unlinkSync(link);
      symlinkSync(join(root, other), link, 'junction');
    }
  }
  writeFileSync(join(root, 'build.json'), JSON.stringify(result, null, 2));
  return result;
}

if (import.meta.main) {
  const out = join(process.cwd(), 'runs');
  mkdirSync(out, { recursive: true });
  const root = mkdtempSync(join(out, 'build-'));
  console.log(root);
  const names = process.argv.slice(2);
  const info = await build(names.length ? names : Object.keys(catalog), root);
  if (Object.values(info.packages).some((p) => p.error)) {
    process.exitCode = 1;
  }
}
