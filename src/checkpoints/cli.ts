import { createRequire } from 'node:module';
import { readCheckpoint } from './index.js';
import { SqliteStore } from './sqlite.js';

const help = `Usage: lakeflow checkpoints inspect FILE PIPELINE

Open a SQLite checkpoint store read-only and print the pipeline state as JSON.
Offsets keep their full precision as decimal strings.

Options:
  -h, --help  Show this help
  --version   Print the installed version

Example:
  lakeflow checkpoints inspect progress.sqlite orders`;

async function main(args: string[]) {
  if (args.length === 1 && args[0] === '--version') {
    const { version } = createRequire(import.meta.url)('../../package.json') as { version: string };
    console.log(version);
    return;
  }
  if (args.length === 1 && ['--help', '-h'].includes(args[0]!)) {
    console.log(help);
    return;
  }
  if (args[0] !== 'inspect' || args.length !== 3) {
    throw new Error(
      'Usage: lakeflow checkpoints inspect FILE PIPELINE. Run lakeflow checkpoints --help for details.',
    );
  }
  const store = new SqliteStore(args[1]!, { readOnly: true });
  try {
    const result = await readCheckpoint(store, args[2]!);
    if (!result) {
      throw new Error('Unknown pipeline ' + args[2]);
    }
    console.log(
      JSON.stringify(
        result,
        (_, value: unknown) => {
          if (typeof value === 'bigint') {
            return value.toString();
          }
          if (value instanceof Map) {
            return Object.fromEntries(value);
          }
          if (value instanceof Uint8Array) {
            return { bytes: value.byteLength };
          }
          return value;
        },
        2,
      ),
    );
  } finally {
    store.close();
  }
}

export const cli = (args: string[]) =>
  main(args).catch((error: unknown) => {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  });
