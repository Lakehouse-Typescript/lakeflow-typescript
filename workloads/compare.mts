import { execFileSync } from 'node:child_process';
import { mkdir, mkdtemp, readFile, realpath, rename, writeFile } from 'node:fs/promises';
import { cpus } from 'node:os';
import { basename, join, relative } from 'node:path';
import { engines } from './build.mjs';
import { catalog } from './catalog.mjs';
import { median, summarize } from './report.mjs';
import { options, sampleOnce, schedule } from './runner.mjs';

const sides = ['before', 'after'] as const;
type Side = (typeof sides)[number];
type Sample = {
  name: string;
  size: number;
  sample: number;
  side: Side;
  ok: boolean;
  units?: number;
  elapsedMs?: number;
};

export function comparison(rows: Sample[], count: number) {
  const group = (side: Side) => rows.filter((r) => r.side === side).sort((a, b) => a.sample - b.sample);
  const a = group('before'),
    b = group('after');
  if (a.length !== count || b.length !== count || !count) {
    return;
  }
  let wins = 0;
  const changes: number[] = [];
  for (let i = 0; i < count; i++) {
    const left = a[i],
      right = b[i];
    if (
      !left.ok ||
      !right.ok ||
      left.sample !== i + 1 ||
      right.sample !== i + 1 ||
      left.units !== right.units ||
      !left.elapsedMs ||
      !right.elapsedMs
    ) {
      return;
    }
    if (right.elapsedMs < left.elapsedMs) {
      wins++;
    }
    changes.push(100 * (1 - right.elapsedMs / left.elapsedMs));
  }
  const before = summarize(a),
    after = summarize(b);
  if (!('elapsedMs' in before) || !('elapsedMs' in after)) {
    return;
  }
  return {
    before,
    after,
    wins,
    saved: 100 * (1 - after.elapsedMs / before.elapsedMs),
    paired: median(changes),
  };
}

async function main() {
  const [left, right, ...args] = process.argv.slice(2);
  const config = options(args);
  if (!left || !right || config.help || config.built || config.list) {
    throw new Error(
      'Usage: node workloads/compare.mts BEFORE AFTER [names...] [--sizes=100000,1000000] [--samples=3] [--timeout-ms=240000]',
    );
  }
  const roots = { before: await realpath(left), after: await realpath(right) };
  const builds = { before: {}, after: {} };
  const full = config.names.length === Object.keys(catalog).length;
  for (const side of sides) {
    const manifest = JSON.parse(await readFile(join(roots[side], 'build.json'), 'utf8'));
    const extra: Partial<Record<keyof typeof catalog, string>> = engines;
    for (const name of config.names as (keyof typeof catalog)[]) {
      for (const dep of [...catalog[name].packages, extra[name]]) {
        if (!dep) {
          continue;
        }
        const pkg = manifest.packages[dep];
        if (!pkg || pkg.error) {
          throw new Error(`${side} ${dep}: ${pkg?.error ?? 'missing build'}`);
        }
      }
    }
    builds[side] = manifest;
    if (full) {
      execFileSync(process.execPath, [join(import.meta.dirname, 'check-types.mjs')], {
        env: { ...process.env, PIPELINE_BUILDS: roots[side] },
        stdio: 'inherit',
        timeout: 120000,
      });
    }
  }

  const parent = join(process.cwd(), 'runs');
  await mkdir(parent, { recursive: true });
  const dir = await mkdtemp(join(parent, 'paired-'));
  console.log(dir);
  const samples: Sample[] = [];
  const cpu = cpus()[0]?.model;
  const affinity =
    process.platform === 'linux'
      ? (await readFile('/proc/self/status', 'utf8')).match(/^Cpus_allowed_list:\s*(.+)$/m)?.[1]
      : undefined;
  const report = {
    started: new Date().toISOString(),
    node: process.version,
    cpu,
    affinity,
    roots,
    builds,
    contracts: full ? 'passed on both builds' : 'subset run',
    config,
    samples,
  };
  const json = join(dir, 'results.json');
  for (const job of schedule(config)) {
    const order = (job.sample + config.names.indexOf(job.name) + config.sizes.indexOf(job.size)) % 2;
    for (const side of order ? sides : sides.toReversed()) {
      process.env.PIPELINE_BUILDS = roots[side];
      const result = await sampleOnce(job, config.timeoutMs);
      samples.push({ side, ...result });
      console.log(
        side,
        job.name,
        job.size,
        job.sample,
        result.ok ? Math.round(result.elapsedMs) + ' ms' : result.error,
      );
      if (!result.ok) {
        process.exitCode = 1;
      }
      await writeFile(json + '.tmp', JSON.stringify(report, null, 2) + '\n');
      await rename(json + '.tmp', json);
    }
  }
  const link = (root: string) => `[${basename(root)}](${encodeURI(relative(dir, join(root, 'build.json')))})`;
  const lines = [
    '# Paired pipeline results',
    '',
    `**${samples.filter((r) => r.ok).length}/${samples.length} checks passed.** ${full ? 'Strict consumer contracts passed on both builds.' : 'This subset covers runtime checks. Full comparisons also check strict consumer types.'}`,
    '',
    `${link(roots.before)} → ${link(roots.after)}. ${report.started}. Node ${process.version} on ${cpu}${affinity ? ' (CPUs ' + affinity + ')' : ''}.`,
    '',
    'Each pair runs the same input in fresh processes, alternating which build runs first. Times include setup, I/O and shutdown. Imports, fixtures and verification run outside the timer. Time saved compares median wall times. Paired savings give the median percentage saved within each pair. Wins count faster pairs. Peak RSS includes fixtures and is the maximum across repetitions.',
    '',
    '| Pipeline | Inputs | Before ms | After ms | Time saved | Paired savings | Wins | Peak MiB before → after |',
    '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |',
  ];
  for (const name of config.names) {
    for (const size of config.sizes) {
      const result = comparison(
        samples.filter((r) => r.name === name && r.size === size),
        config.samples,
      );
      if (!result) {
        lines.push(`| ${name} | ${size} | - | - | incomplete | - | - | - |`);
        process.exitCode = 1;
        continue;
      }
      const { before, after, wins, saved, paired } = result;
      lines.push(
        `| ${name} | ${before.units.toLocaleString('en-US')} | ${before.elapsedMs.toFixed(1)} | ${after.elapsedMs.toFixed(1)} | ${saved.toFixed(1)}% | ${paired.toFixed(1)}% | ${wins}/${config.samples} | ${Math.round(before.peakMiB)} → ${Math.round(after.peakMiB)} |`,
      );
    }
  }
  lines.push('', '[Raw timings, stages, checked results and source digests](results.json)', '');
  await writeFile(join(dir, 'report.md'), lines.join('\n'));
  console.log(lines.join('\n'));
}

if (import.meta.main) {
  await main();
}
