import { execFileSync } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const work = mkdtempSync(join(tmpdir(), 'lakeflow-local-'));
const modules = join(work, 'node_modules');

function copyProject(source, destination, extras = []) {
  mkdirSync(destination, { recursive: true });
  for (const file of ['package.json', 'tsconfig.json', 'src', ...extras]) {
    cpSync(join(source, file), join(destination, file), { recursive: true });
  }
}

function run(cwd, ...args) {
  execFileSync(process.execPath, args, { cwd, stdio: 'inherit' });
}

// Compile isolated copies so the check uses the current sources and leaves sibling builds untouched.
try {
  copyProject(root, work, ['test', 'examples', 'tsconfig.test.json']);
  mkdirSync(modules);
  for (const name of [
    '@types',
    'spark-sql',
    'typescript',
    'arrow-typescript',
    'avro-type',
    'iceberg-catalog',
  ]) {
    symlinkSync(join(root, 'node_modules', name), join(modules, name), 'dir');
  }
  for (const [name, directory] of [
    ['iceberg-typescript', process.env.ICEBERG_DIR ?? join(root, '../iceberg-typescript')],
    ['delta-typescript', process.env.DELTA_DIR ?? join(root, '../delta typescript')],
  ]) {
    const source = resolve(directory);
    const pkg = JSON.parse(readFileSync(join(source, 'package.json'), 'utf8'));
    if (pkg.name !== name) throw new Error(`Expected ${name} at ${source}`);
    console.log(`Compiling ${pkg.name} ${pkg.version} from ${source}`);
    const target = join(modules, name);
    copyProject(source, target);
    symlinkSync(join(source, 'node_modules'), join(target, 'node_modules'), 'dir');
    run(target, 'node_modules/typescript/bin/tsc', '-p', 'tsconfig.json');
  }
  run(work, 'node_modules/typescript/bin/tsc', '-p', 'tsconfig.json');
  run(work, 'node_modules/typescript/bin/tsc', '-p', 'tsconfig.test.json');
  run(work, '--test', 'test/**/*.test.mjs');
} finally {
  rmSync(work, { recursive: true, force: true });
}
