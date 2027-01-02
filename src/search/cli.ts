import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { fuse } from './index.js';

const help = `Usage: lakeflow search query [FILE | -] [options]

Fuse a JSON array of best-first rankings. Read stdin with - or omit FILE.
Give each source a unique name and the same snapshot. Quote IDs to preserve
every digit. Output a JSON page with snapshot, total, hits and nextOffset.

  --method METHOD     rrf (default), qdrant-rrf, relative or dbsf
  --k N               Rank constant (60 for rrf, 2 for qdrant-rrf)
  --snapshot TOKEN    Require this string snapshot
  --limit N           Page size (default 10, use 0 for count only)
  --offset N          Skip the first N matches (default 0)
  --min-sources N     Require at least N matching sources (default 1)
  --min-score VALUE   Set a score threshold, e.g. --min-score=-0.1
  --explain           Include each source's rank, score and contribution
  -h, --help          Show this help
  --version           Print the installed version

Examples:
  lakeflow search query rankings.json --limit 5 --explain
  echo '[{"name":"text","snapshot":"v7","hits":[{"id":"9007199254740993","score":12}]}]' | lakeflow search query -
`;

function rankings(path: string) {
  const bytes = readFileSync(path === '-' ? 0 : path);
  const text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
  let input;
  try {
    input = JSON.parse(text);
  } catch (error) {
    throw new Error('Invalid JSON in ' + (path === '-' ? 'stdin' : path) + ': ' + String(error));
  }
  if (!Array.isArray(input)) {
    throw new Error('Expected a JSON array of rankings');
  }
  for (const [i, list] of input.entries()) {
    if (!Array.isArray(list?.hits)) {
      throw new Error('Expected a hits array in ranking ' + i);
    }
    for (const [j, hit] of list.hits.entries()) {
      if (typeof hit?.id !== 'string' || !hit.id.length) {
        throw new Error(`Quote each ID as a nonempty string in JSON (ranking ${i}, hit ${j})`);
      }
    }
  }
  return input;
}

function main([command, ...args]: string[]) {
  if (command === '--version' && args.length === 0) {
    const { version } = JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8'));
    return console.log(version);
  }
  if (!command || command === '--help' || command === '-h') {
    return process.stdout.write(help);
  }
  if (command !== 'query') {
    throw new Error('Expected the query command');
  }
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      explain: { type: 'boolean' },
      method: { type: 'string' },
      k: { type: 'string' },
      snapshot: { type: 'string' },
      limit: { type: 'string' },
      offset: { type: 'string' },
      'min-sources': { type: 'string' },
      'min-score': { type: 'string' },
    },
  });
  if (values.help) {
    return process.stdout.write(help);
  }
  if (positionals.length > 1) {
    throw new Error('Provide one JSON file or use - for stdin');
  }
  function number(key: 'k' | 'limit' | 'offset' | 'min-sources' | 'min-score') {
    const text = values[key];
    if (text === undefined) {
      return;
    }
    const pattern = key === 'min-score' ? /^-?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i : /^\d+$/;
    if (!pattern.test(text)) {
      throw new Error('Invalid number for --' + key);
    }
    return Number(text);
  }
  const options = {
    method: values.method,
    k: number('k'),
    snapshot: values.snapshot,
    limit: number('limit'),
    offset: number('offset'),
    minSources: number('min-sources'),
    minScore: number('min-score'),
    explain: values.explain,
  };
  const page = fuse(
    rankings(positionals[0] ?? '-'),
    Object.fromEntries(Object.entries(options).filter(([, value]) => value !== undefined)),
  );
  process.stdout.write(JSON.stringify(page) + '\n');
}

export function cli(args: string[]) {
  try {
    main(args);
  } catch (error) {
    console.error(
      'lakeflow search: ' +
        (error instanceof Error ? error.message : String(error)) +
        '\nRun lakeflow search query --help for usage.',
    );
    process.exitCode = 1;
  }
}
