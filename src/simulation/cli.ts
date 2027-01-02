import { parseArgs } from 'node:util';
import { readFile, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { checkRegister, checkDeliveries } from '../verification/index.js';
import { simulateCheckpoints, simulateDelivery, stressCheckpoints } from './index.js';

const help = `lakeflow simulate [module] [--seed 1] [--seeds 1] [--workers 3] [--rounds 4] [--out file]
lakeflow simulate --scenario delivery [--seed 1] [--seeds 1] [--rounds 4] [--out file]
lakeflow stress [--workers 4] [--rounds 8] [--out file]
lakeflow verify-history <file> [--max-states 50000]

Use a trusted module exporting a simulate(options) function that returns a register history.
The first unsuccessful seed or the last successful seed is saved with --out.`;

const encode = (value: unknown) =>
  JSON.stringify(value, (_, v) => (typeof v === 'bigint' ? String(v) : v), 2);

function deliveryVerdict(input: { sinks: string[]; history: unknown[]; rounds: number }) {
  if (!Number.isSafeInteger(input.rounds) || input.rounds < 1) {
    throw new Error('Invalid delivery round count');
  }
  const history = JSON.parse(encode(input.history), (key, value) => {
    if (!['from', 'to', 'epoch'].includes(key)) {
      return value;
    }
    if (typeof value !== 'string' || !/^(0|[1-9][0-9]*)$/.test(value)) {
      throw new Error('Expected decimal offsets and epochs');
    }
    return BigInt(value);
  });
  const result = checkDeliveries(history, input.sinks, 0n, BigInt(input.rounds));
  if (!result.ok) {
    return { verdict: 'invalid', reason: result.reason, index: result.index, offset: result.offset };
  }
  return { verdict: 'valid', offset: result.offset };
}

function parse(command: string, args: string[]) {
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      seed: { type: 'string' },
      seeds: { type: 'string' },
      workers: { type: 'string' },
      rounds: { type: 'string' },
      out: { type: 'string' },
      'max-states': { type: 'string' },
      scenario: { type: 'string' },
    },
  });
  if (values.help) {
    console.log(help);
    return;
  }
  const allowed: Record<string, string[]> = {
    stress: ['workers', 'rounds', 'out'],
    simulate: ['workers', 'rounds', 'seed', 'seeds', 'out', 'scenario'],
    'verify-history': ['max-states'],
  };
  if (positionals.length > 1 || Object.keys(values).some((key) => !allowed[command]!.includes(key))) {
    throw new Error(help);
  }
  return { values, file: positionals[0] };
}

async function verify(file: string, maxStates?: string) {
  const input = JSON.parse(await readFile(file, 'utf8'));
  if (input.scenario === 'delivery') {
    if (maxStates !== undefined) {
      throw new Error(help);
    }
    return deliveryVerdict(input);
  }
  return checkRegister(input.history ?? input, { maxStates: Number(maxStates ?? 50000) });
}

function parameters(command: string, { file, values }: NonNullable<ReturnType<typeof parse>>) {
  const stress = command === 'stress';
  const delivery = values.scenario === 'delivery';
  if (
    (stress && file) ||
    (values.scenario !== undefined && (!delivery || file || values.workers !== undefined))
  ) {
    throw new Error(help);
  }
  const seed = Number(values.seed ?? 1),
    seeds = Number(values.seeds ?? 1);
  if (
    !Number.isSafeInteger(seeds) ||
    seeds < 1 ||
    !Number.isSafeInteger(seed) ||
    seed < 0 ||
    seed + seeds - 1 > 0xffffffff
  ) {
    throw new Error(help);
  }
  const workers = Number(values.workers ?? (stress ? 4 : 3)),
    rounds = Number(values.rounds ?? (stress ? 8 : 4));
  if (!Number.isSafeInteger(workers) || workers < 1 || !Number.isSafeInteger(rounds) || rounds < 1) {
    throw new Error(help);
  }
  return { stress, delivery, seed, seeds, workers, rounds };
}

export async function simulationCli(command: string, args: string[]) {
  const parsed = parse(command, args);
  if (!parsed) {
    return;
  }
  const { file, values } = parsed;
  if (command === 'verify-history') {
    if (!file) {
      throw new Error(help);
    }
    const result = await verify(file, values['max-states']);
    console.log(encode(result));
    if (result.verdict !== 'valid') {
      process.exitCode = 1;
    }
    return;
  }
  const { stress, delivery, seed, seeds, workers, rounds } = parameters(command, parsed);
  const custom = file ? (await import(pathToFileURL(resolve(file)).href)).simulate : undefined;
  if (file && typeof custom !== 'function') {
    throw new Error(help);
  }
  for (let i = 0; i < seeds; i++) {
    const options = { seed: seed + i, workers, rounds };
    let report;
    if (delivery) {
      const run = await simulateDelivery(options);
      report = {
        scenario: 'delivery',
        sinks: run.sinks,
        history: run.history,
        trace: run.trace,
        verdict: run.ok ? 'valid' : 'invalid',
        offset: run.offset,
        ...(!run.ok && { reason: run.reason, index: run.index }),
      };
    } else {
      let run;
      if (stress) {
        run = await stressCheckpoints({ workers, rounds });
      } else if (custom) {
        run = await custom(options);
      } else {
        run = await simulateCheckpoints(options);
      }
      const { history, trace } = run;
      const result = custom ? checkRegister(history) : run;
      report = {
        workers,
        history,
        trace,
        verdict: result.verdict,
        states: result.states,
        reason: result.reason,
        order: result.order,
      };
    }
    if (report.verdict === 'valid' && i + 1 < seeds) {
      continue;
    }
    const config = { command, rounds, ...(!stress && { seed: options.seed, seeds: i + 1 }) };
    if (values.out) {
      await writeFile(values.out, encode({ ...config, ...report }) + '\n', { flag: 'wx' });
    }
    const { history, trace: _, ...summary } = report;
    if ('order' in summary) {
      delete summary.order;
    }
    console.log(encode({ ...config, ...summary, operations: history.length }));
    if (report.verdict !== 'valid') {
      process.exitCode = 1;
    }
    break;
  }
}
