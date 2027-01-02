import { createRequire } from 'node:module';
import { readFile, open } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import {
  checkLatest,
  createPlan,
  parsePlan,
  runReplay,
  serializePlan,
  type ReplayAdapter,
  type LatestModel,
} from './index.js';

const help = `Usage:
  lakeflow replay plan EVENTS [--seed N] [--window N] [--duplicate P] [--lost-ack P] [--restart P]
  lakeflow replay run PLAN --adapter ./adapter.mjs [--history OUTPUT.ndjson] [keys]
  lakeflow replay check EVENTS ACTUAL [keys]

Options:
  -h, --help  Show this help
  --version   Print the installed version

Example:
  lakeflow replay plan examples/replay/events.ndjson --seed 17 --window 6 > plan.json

Keys: --key tenant,id --revision revision [--deleted tombstone] [--limit 50]
Events: a JSON array or a .jsonl or .ndjson file. Plan prints a portable plan to stdout.
Run loads the default factory in the supplied local adapter module.
Exit status: 0 match, 1 divergence, 2 input or execution error.`;

type Row = Record<string, unknown>;

function parse(text: string): unknown {
  return JSON.parse(text, (_key: string, value: unknown, context?: { source?: string }) => {
    if (typeof value !== 'number' || Number.isSafeInteger(value)) {
      return value;
    }
    if (context?.source && /^-?\d+$/.test(context.source)) {
      return BigInt(context.source);
    }
    if (!Number.isFinite(value) || Number.isInteger(value)) {
      throw new Error('Use plain integer tokens for large integers');
    }
    return value;
  });
}

async function rows(path: string): Promise<Row[]> {
  const text = new TextDecoder('utf-8', { fatal: true }).decode(await readFile(path));
  const values = /\.(ndjson|jsonl)$/i.test(path)
    ? text.split(/\r?\n/).flatMap((line, index) => {
        if (!line.trim()) {
          return [];
        }
        try {
          return [parse(line)];
        } catch {
          throw new Error('Invalid JSON on line ' + (index + 1));
        }
      })
    : parse(text);
  if (
    !Array.isArray(values) ||
    values.some((row) => row === null || typeof row !== 'object' || Array.isArray(row))
  ) {
    throw new TypeError('Expected an array of records in ' + path);
  }
  return values;
}

function json(value: unknown) {
  return JSON.stringify(value, (_, item: unknown) => (typeof item === 'bigint' ? item.toString() : item));
}

function numeric(input: string | undefined, fallback: number): number {
  if (input === undefined) {
    return fallback;
  }
  if (!input.trim()) {
    throw new TypeError('Expected a numeric argument');
  }
  return Number(input);
}

async function main(args: string[]) {
  if (args.length === 1 && args[0] === '--version') {
    const { version } = createRequire(import.meta.url)('../../package.json') as { version: string };
    console.log(version);
    return;
  }
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      key: { type: 'string' },
      revision: { type: 'string' },
      deleted: { type: 'string' },
      limit: { type: 'string' },
      seed: { type: 'string' },
      window: { type: 'string' },
      duplicate: { type: 'string' },
      'lost-ack': { type: 'string' },
      restart: { type: 'string' },
      adapter: { type: 'string' },
      history: { type: 'string' },
    },
  });
  if (values.help) {
    return console.log(help);
  }
  const [command, file, actual] = positionals;
  if (
    !command ||
    !file ||
    !['plan', 'run', 'check'].includes(command) ||
    positionals.length !== (command === 'check' ? 3 : 2)
  ) {
    throw new Error(help);
  }
  const allowed = new Set(
    command === 'plan'
      ? ['seed', 'window', 'duplicate', 'lost-ack', 'restart']
      : ['key', 'revision', 'deleted', 'limit'],
  );
  if (command === 'run') {
    allowed.add('adapter').add('history');
  }
  for (const option of Object.keys(values)) {
    if (!allowed.has(option)) throw new Error('Unexpected option --' + option + ' for ' + command);
  }
  if (command === 'plan') {
    const plan = createPlan(await rows(file), {
      seed: numeric(values.seed, 1),
      shuffleWindow: numeric(values.window, 1),
      duplicateRate: numeric(values.duplicate, 0.2),
      lostAckRate: numeric(values['lost-ack'], 0.1),
      restartRate: numeric(values.restart, 0.1),
    });
    console.log(serializePlan(plan));
    return;
  }
  const fields = (values.key ?? 'id').split(',');
  if (fields.some((f) => !f) || new Set(fields).size !== fields.length) {
    throw new TypeError('Expected distinct key names');
  }
  const rev = values.revision ?? 'revision';
  const limit = numeric(values.limit, 50);
  if (!Number.isSafeInteger(limit) || limit < 0) {
    throw new RangeError('Expected a nonnegative limit');
  }
  const model: LatestModel<Row> = {
    key: (row) =>
      fields.map((field) => {
        if (!Object.hasOwn(row, field) || row[field] == null) {
          throw new Error('Missing key field ' + field);
        }
        return row[field];
      }),
    revision: (row) => row[rev] as number | bigint,
    deleted: (row) => values.deleted !== undefined && row[values.deleted] === true,
    maxIssues: limit,
  };
  if (command === 'check') {
    const comparison = checkLatest(await rows(file), await rows(actual!), model);
    console.log(json(comparison));
    if (!comparison.ok) {
      process.exitCode = 1;
    }
    return;
  }
  if (!values.adapter) {
    throw new Error('Supply --adapter ./adapter.mjs');
  }
  const plan = parsePlan<Row>(await readFile(file, 'utf8'));
  const module = await import(pathToFileURL(resolve(values.adapter)).href);
  if (typeof module.default !== 'function') {
    throw new TypeError('Expected an adapter factory as default export');
  }
  const history = values.history ? await open(values.history, 'wx') : undefined;
  try {
    const adapter: ReplayAdapter<Row> & { close?: () => unknown } = await module.default();
    try {
      const result = await runReplay(plan, adapter, model, {
        onHistory: async (entry) => {
          if (history) {
            await history.writeFile(json(entry) + '\n');
          }
        },
      });
      const { rows: _rows, history: _history, ...summary } = result;
      console.log(json(summary));
      if (!result.ok) {
        process.exitCode = 1;
      }
    } finally {
      await adapter.close?.();
    }
  } finally {
    await history?.close();
  }
}

export const cli = (args: string[]) =>
  main(args).catch((error: unknown) => {
    console.error(error instanceof Error ? error.message : String(error));
    if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
      console.error('Run lakeflow replay --help for usage.');
    }
    process.exitCode = 2;
  });
