import { catalog } from './catalog.mjs';

export function median(values) {
  const sorted = values.toSorted((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

export function summarize(rows) {
  const passed = rows.filter((row) => row.ok);
  const counts = { passed: passed.length, total: rows.length };
  // A partial pass must remain visible, never a deceptively fast data point.
  if (!passed.length || passed.length !== rows.length) {
    return counts;
  }
  const durations = rows.map((row) => row.elapsedMs);
  const elapsedMs = median(durations);
  const stages = Object.entries(rows[0].stages)
    .map(([stage]) => ({
      stage,
      ms: median(rows.map((row) => row.stages[stage])),
    }))
    .sort((a, b) => b.ms - a.ms);
  return {
    ...counts,
    elapsedMs,
    minMs: Math.min(...durations),
    maxMs: Math.max(...durations),
    units: rows[0].units,
    rate: (rows[0].units * 1000) / elapsedMs,
    peakMiB: Math.max(...rows.map((row) => row.peakMiB)),
    stages,
  };
}

const number = (n) => n.toLocaleString('en-US', { maximumFractionDigits: 1 });
const cell = (s) => String(s).replaceAll('|', '\\|').replaceAll('\n', ' ');

export function markdown(report) {
  const { config, host, samples, packages } = report;
  const passed = samples.filter((row) => row.ok).length;
  const single = config.samples === 1;
  const total = config.names.length * config.sizes.length * config.samples;
  const direct = new Set(config.names.flatMap((name) => catalog[name].packages));
  const dirty = Object.values(packages).filter((p) => p.dirty).length;
  const lines = [
    '# Local pipeline results',
    '',
    `**${passed}/${total} samples passed** across ${config.names.length} pipelines and ${direct.size} direct packages. ${report.started}.`,
    '',
    `${report.source}. ${host.node} on ${host.platform} ${host.arch}, ${host.cpu}, ${host.cpus} logical CPUs.`,
    ...(report.buildTime
      ? [
          `Source snapshot started ${report.buildTime}. ${dirty} of ${Object.keys(packages).length} working trees had uncommitted changes. Selected workspace packages use local builds with the other dependencies already installed in each checkout.`,
        ]
      : []),
    ...(report.types
      ? [
          '',
          `Strict TypeScript consumer examples **${report.types.ok ? 'passed' : 'failed'}**. The check covers public handoffs and skips library declaration internals.`,
        ]
      : []),
    '',
    '## Performance',
    '',
    'Each sample starts a fresh process. Wall time includes service startup, processing, local I/O and shutdown. It excludes imports, input generation, reference calculations and verification. Peak RSS includes imports, generated inputs and reference data through the end of processing. Compare sizes within a pipeline. Units differ across pipelines.',
    '',
    single
      ? '| Pipeline | Input | Passed | Wall ms | Input units/s | Peak MiB | Longest timed stage (ms) |'
      : '| Pipeline | Input | Passed | Median ms | Range ms | Input units/s | Peak MiB | Longest timed stage (median ms) |',
    single
      ? '| --- | ---: | ---: | ---: | ---: | ---: | --- |'
      : '| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |',
  ];
  for (const name of config.names) {
    for (const size of config.sizes) {
      const group = samples.filter((r) => r.name === name && r.size === size);
      const s = summarize(group);
      const lead = `| ${name} | ${number(s.units ?? size)} ${catalog[name].unit} | ${s.passed}/${config.samples} |`;
      if (s.total !== config.samples || !s.elapsedMs) {
        lines.push(lead + ' - |'.repeat(single ? 4 : 5));
      } else {
        const slow = s.stages[0];
        const range = single ? '' : ` ${number(s.minMs)}–${number(s.maxMs)} |`;
        lines.push(
          `${lead} ${number(s.elapsedMs)} |${range} ${number(s.rate)} | ${number(s.peakMiB)} | ${cell(slow.stage)} (${number(slow.ms)}) |`,
        );
      }
    }
  }
  const loads = samples.flatMap((row) => (row.load ? [row.load[0]] : []));
  if (loads.length) {
    lines.push(
      '',
      `One-minute host load at sample start ranged from ${number(Math.min(...loads))} to ${number(Math.max(...loads))}. The JSON records each sample’s CPU time, import time, stage timings and load.`,
    );
  }
  lines.push('', '## Checks and API observations', '');
  for (const name of config.names) {
    const entry = catalog[name];
    const largest = samples.filter((s) => s.name === name && s.ok).sort((a, b) => b.size - a.size)[0];
    lines.push(`### ${name}`, '', entry.packages.join(' · '), '', entry.check, '');
    if (largest) {
      lines.push(
        entry.api,
        '',
        `Verified example at ${number(largest.units)} ${entry.unit}`,
        '',
        '```json',
        JSON.stringify(largest.evidence, null, 2),
        '```',
        '',
      );
    }
  }
  const failures = samples.filter((r) => !r.ok);
  if (failures.length || report.types?.ok === false) {
    lines.push('## Diagnostics', '');
    if (report.types?.error) {
      lines.push('```text', report.types.error, '```', '');
    }
    for (const row of failures) {
      lines.push(
        `### ${row.name} · ${row.size} · sample ${row.sample} · ${row.phase}`,
        '',
        '```text',
        row.error,
        '```',
        '',
      );
    }
  }
  lines.push(
    '## Package versions',
    '',
    '| Package | Version | Revision | Working tree |',
    '| --- | --- | --- | --- |',
  );
  for (const [name, p] of Object.entries(packages).sort()) {
    lines.push(
      `| ${name} | ${p.version ?? 'unavailable'} | ${p.head?.slice(0, 12) ?? '-'} | ${p.error ? 'unavailable' : p.dirty === undefined ? 'existing build' : p.dirty ? 'modified' : 'clean'} |`,
    );
  }
  return lines.join('\n') + '\n';
}
