import { pathToFileURL } from 'node:url';

const [, , scenario, requested] = process.argv;
let phase = 'import';
const stages = {};
async function stage(name, operation) {
  phase = name;
  const start = performance.now();
  const result = await operation();
  stages[name] = (stages[name] ?? 0) + performance.now() - start;
  phase = 'run';
  return result;
}

try {
  const start = performance.now();
  const { prepare } = await import(pathToFileURL(scenario));
  const importMs = performance.now() - start;
  phase = 'prepare';
  const size = Number(requested);
  const workload = prepare(size);
  phase = 'run';
  const cpu = process.cpuUsage();
  const begin = performance.now();
  const actual = await workload.run({ stage, dir: process.cwd() });
  const elapsedMs = performance.now() - begin;
  const { user, system } = process.cpuUsage(cpu);
  const peakMiB = process.resourceUsage().maxRSS / 1024;
  phase = 'verify';
  const evidence = await workload.verify(actual);
  process.send({
    ok: true,
    units: workload.units ?? size,
    evidence,
    stages,
    importMs,
    elapsedMs,
    peakMiB,
    cpuMs: (user + system) / 1000,
  });
} catch (error) {
  process.send({ ok: false, phase, error: String(error.stack ?? error).slice(0, 4000), stages });
  process.exitCode = 1;
}
