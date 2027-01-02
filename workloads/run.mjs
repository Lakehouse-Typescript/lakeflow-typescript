import { execFileSync } from 'node:child_process';
import { mkdir, mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { arch, cpus, platform, tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { build, engines } from './build.mjs';
import { catalog, repoFor } from './catalog.mjs';
import { markdown } from './report.mjs';
import { options, sampleOnce, schedule } from './runner.mjs';

const usage = `lakeflow bench [names...] [options]
  --list              Show the pipeline checks
  --benchmark         1k, 10k and 100k inputs with three samples each
  --sizes=32,1000     Override input sizes (minimum 32, default 1000)
  --samples=3         Fresh processes per size (default 1)
  --timeout-ms=120000 Limit per worker, including imports and verification
  --built             Use existing sibling builds, skipping the fresh build`;

async function existingPackages(names) {
  const packages = {};
  for (const name of new Set(names.flatMap((key) => catalog[key].packages))) {
    try {
      const { version } = JSON.parse(await readFile(join(repoFor(name), 'package.json'), 'utf8'));
      packages[name] = { version };
    } catch (error) {
      packages[name] = { error: error.message };
    }
  }
  return { packages };
}

async function measure(config, info, source) {
  const parent = join(process.cwd(), 'runs');
  await mkdir(parent, { recursive: true });
  const dir = await mkdtemp(join(parent, 'pipelines-'));
  console.log('Results', dir);
  const cores = cpus();
  const report = {
    started: new Date().toISOString(),
    source,
    buildTime: info.created,
    config,
    packages: info.packages,
    host: {
      node: process.version,
      platform: platform(),
      arch: arch(),
      cpu: cores[0]?.model,
      cpus: cores.length,
    },
    samples: [],
  };
  if (config.names.length === Object.keys(catalog).length) {
    try {
      const log = execFileSync(process.execPath, [join(import.meta.dirname, 'check-types.mjs')], {
        encoding: 'utf8',
        timeout: 120000,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      console.log(log.trim());
      report.types = { ok: true };
    } catch (error) {
      report.types = {
        ok: false,
        error: [error.message, error.stdout, error.stderr].join('\n').slice(-5000),
      };
      console.error(report.types.error);
      process.exitCode = 1;
    }
  }
  for (const job of schedule(config)) {
    const deps = [...catalog[job.name].packages, engines[job.name]].filter(Boolean);
    const invalid = deps.find((name) => info.packages[name]?.error || (info.created && !info.packages[name]));
    const result = invalid
      ? {
          ...job,
          ok: false,
          phase: 'build',
          error: `${invalid} - ${info.packages[invalid]?.error ?? 'missing from snapshot'}`,
        }
      : await sampleOnce(job, config.timeoutMs);
    report.samples.push(result);
    const label = `${job.name} ${job.size} #${job.sample}`;
    if (result.ok) {
      console.log('PASS', label, Math.round(result.elapsedMs), 'ms');
    } else {
      console.error('FAIL', label, result.phase, result.error.slice(0, 500));
      process.exitCode = 1;
    }
    const json = join(dir, 'results.json');
    await writeFile(json + '.tmp', JSON.stringify(report, null, 2) + '\n');
    await rename(json + '.tmp', json);
    await writeFile(join(dir, 'report.md'), markdown(report));
  }
  console.log(join(dir, 'report.md'));
}

export async function run(args) {
  const config = options(args);
  if (config.help) {
    return console.log(usage);
  }
  if (config.list) {
    for (const name of config.names) {
      console.log(name.padEnd(10), catalog[name].check);
    }
    return;
  }
  if (process.env.PIPELINE_BUILDS) {
    if (config.built) {
      throw new Error('Use either PIPELINE_BUILDS or --built.');
    }
    process.env.PIPELINE_BUILDS = resolve(process.env.PIPELINE_BUILDS);
    const info = JSON.parse(await readFile(join(process.env.PIPELINE_BUILDS, 'build.json'), 'utf8'));
    return measure(config, info, 'Isolated workspace builds');
  }
  if (config.built) {
    return measure(config, await existingPackages(config.names), 'Existing sibling builds');
  }
  const root = await mkdtemp(join(tmpdir(), 'pipeline-build-'));
  try {
    const info = await build(config.names, root);
    process.env.PIPELINE_BUILDS = root;
    await measure(config, info, 'Fresh workspace builds');
  } finally {
    await rm(root, { recursive: true, force: true, maxRetries: 3 });
  }
}

if (import.meta.main) {
  run(process.argv.slice(2)).catch((error) => {
    console.error(error.message);
    process.exitCode = 1;
  });
}
