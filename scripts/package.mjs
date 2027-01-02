import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const dir = mkdtempSync(join(tmpdir(), 'lakeflow-consumer-'));
const modules = join(dir, 'node_modules');
const workspace = resolve(process.env.LAKEFLOW_WORKSPACE ?? join(root, '..'));
const search = process.argv.includes('--search');
const run = (cmd, args, cwd = dir) =>
  execFileSync(cmd, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] });
const node = (...args) => run(process.execPath, args);
const cli = (...args) => run(join(modules, '.bin', 'lakeflow'), args);
function pack(cwd) {
  const [record] = JSON.parse(
    run('npm', ['pack', '--json', '--ignore-scripts', '--pack-destination', dir], cwd),
  );
  return join(dir, record.filename);
}
try {
  const tarballs = [pack(root)];
  if (search) {
    for (const name of ['lucene-typescript', 'faiss-typescript', 'qdrant-typescript']) {
      tarballs.push(pack(join(workspace, name)));
    }
  }
  writeFileSync(join(dir, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
  run('npm', [
    'install',
    '--ignore-scripts',
    '--no-fund',
    '--no-audit',
    search ? '--prefer-offline' : '--offline',
    ...tarballs,
  ]);
  const pkg = JSON.parse(readFileSync(join(modules, 'lakeflow/package.json'), 'utf8'));
  assert.equal(cli('--version').trim(), pkg.version);
  for (const name of [
    'checkpoints',
    'diff',
    'replay',
    'pilot',
    'branch',
    'search',
    'simulate',
    'stress',
    'verify-history',
    'bench',
  ]) {
    assert.match(cli(name, '--help'), /lakeflow/);
  }
  const optional = new Set(['./iceberg', './delta', './branch', './sql', './types/arrow']);
  const imports = Object.keys(pkg.exports)
    .filter((key) => key !== './package.json')
    .map((key) => key.replace(/^\./, 'lakeflow'));
  const core = imports.filter((name) => !optional.has(name.replace(/^lakeflow/, '.')));
  const load = (names) =>
    node(
      '--input-type=module',
      '-e',
      'for (const name of ' + JSON.stringify(names) + ') await import(name);',
    );
  load(core);
  const example = join(modules, 'lakeflow/examples');
  const hits = JSON.parse(
    cli('search', 'query', join(example, 'search/rankings.json'), '--limit', '1', '--explain'),
  );
  assert.equal(hits.hits[0].id, '9007199254740993');
  assert.equal(hits.hits[0].contributions.length, 2);
  assert.match(cli('bench', '--list'), /revenue/);
  assert.equal(JSON.parse(cli('run', join(example, 'recovery.mjs'))).verification, 'matched');
  assert.equal(JSON.parse(cli('stress', '--workers', '2', '--rounds', '2')).verdict, 'valid');
  for (const name of ['arrow-typescript', 'iceberg-typescript', 'delta-typescript', 'spark-sql', '@types']) {
    symlinkSync(join(root, 'node_modules', name), join(modules, name), 'dir');
  }
  load(imports);
  const consumer = search ? 'workspace' : 'consumer';
  copyFileSync(join(root, 'scripts/search', consumer + '.mts'), join(dir, 'check.mts'));
  copyFileSync(join(root, 'test/recovery/public-api.mts'), join(dir, 'recovery.mts'));
  writeFileSync(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2024',
        module: 'NodeNext',
        strict: true,
        exactOptionalPropertyTypes: true,
        noUncheckedIndexedAccess: true,
        skipLibCheck: false,
        types: ['node'],
      },
      files: ['check.mts', 'recovery.mts'],
    }),
  );
  node(join(root, 'node_modules/typescript/bin/tsc'), '-p', 'tsconfig.json');
  node('check.mjs');
  if (search) {
    for (const file of ['interop.mjs', 'sync.mjs']) {
      copyFileSync(join(root, 'scripts/search', file), join(dir, file));
      node(file);
    }
  }
  console.log(
    'Verified',
    imports.length,
    'LakeFlow entry points, the installed CLI, and strict consuming types.',
  );
} catch (error) {
  if (error.stdout) {
    console.error(error.stdout);
  }
  throw error;
} finally {
  rmSync(dir, { force: true, recursive: true });
}
