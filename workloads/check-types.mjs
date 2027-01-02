import { spawnSync } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, rm, symlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { catalog, repoFor } from './catalog.mjs';
import { linkPackages } from './runner.mjs';

const tools = join(repoFor('parquet-typescript'), 'node_modules');
const packages = new Set(Object.values(catalog).flatMap((entry) => entry.packages));
const dir = await mkdtemp(join(tmpdir(), 'pipeline-types-'));
try {
  await linkPackages(dir, packages);
  await mkdir(join(dir, 'node_modules/@types'));
  await symlink(join(tools, '@types/node'), join(dir, 'node_modules/@types/node'), 'junction');
  await copyFile(new URL('./contracts.mts', import.meta.url), join(dir, 'contracts.mts'));
  // Check consumer expressions against exported types. Library declaration internals are out of scope.
  const result = spawnSync(
    process.execPath,
    [
      join(tools, 'typescript/bin/tsc'),
      '--strict',
      '--noEmit',
      '--skipLibCheck',
      '--target',
      'ES2024',
      '--module',
      'NodeNext',
      '--types',
      'node',
      'contracts.mts',
    ],
    { cwd: dir, stdio: 'inherit' },
  );
  if (result.error) {
    throw result.error;
  }
  if (result.status !== 0) {
    process.exitCode = result.status ?? 1;
  } else {
    console.log('PASS strict TypeScript consumer contracts (library declaration checks skipped)');
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}
