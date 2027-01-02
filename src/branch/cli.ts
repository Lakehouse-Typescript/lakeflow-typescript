import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { parseArgs } from 'node:util';
import type { MergeOptions } from './index.js';

const usage = `Usage: lakeflow branch COMMAND [arguments] [options]

  list                                 Show saved branches and revisions
  create NAME TABLES.json              Pin named source tables
  read NAME TABLE [--base]             Print the staged or original rows
  append NAME TABLE ROWS.json          Add records in isolation
  overwrite NAME TABLE ROWS.json       Replace the staged table
  diff NAME [TABLE --keys id,region]   Show table changes or row differences
  preview NAME TABLE --keys id,region  Compare edits against main and show conflicting keys
  rebase NAME NEW KEYS.json --revision ID
                                       Stage disjoint edits in a fresh review
  check NAME                           Check heads and print a review revision
  merge NAME [--revision REVISION]     Publish or resume a reviewed change
  drop NAME                            Remove branch references and private files

  --workspace DIR       Review journal directory (default .lakebranch)
  --catalog URL         REST catalog (token from ICEBERG_BEARER_TOKEN)
  --allow-local-files   Allow file IO for a trusted local REST catalog
  --allow-partial       Permit multiple independent publications
  --abandon             Discard pending work after an interrupted merge
  -h, --help            Show this help
  -v, --version         Print the installed version

Example:
  lakeflow branch preview review orders --keys id

Use {"$bigint":"9007199254740993"} for lossless 64-bit input.`;

async function run(args: string[]) {
  const { values, positionals } = parseArgs({
    args,
    allowPositionals: true,
    options: {
      workspace: { type: 'string', default: '.lakebranch' },
      catalog: { type: 'string' },
      'allow-local-files': { type: 'boolean' },
      'allow-partial': { type: 'boolean' },
      revision: { type: 'string' },
      abandon: { type: 'boolean' },
      base: { type: 'boolean' },
      keys: { type: 'string' },
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean', short: 'v' },
    },
  });
  if (values.version) {
    console.log(createRequire(import.meta.url)('../../package.json').version);
    return;
  }
  if (values.help || !positionals.length) {
    console.log(usage);
    return;
  }
  const [command, name, table, file] = positionals;
  const expected: Record<string, number> = {
    list: 1,
    create: 3,
    read: 3,
    append: 4,
    overwrite: 4,
    diff: values.keys ? 3 : 2,
    preview: 3,
    rebase: 4,
    check: 2,
    merge: 2,
    drop: 2,
  };
  if (!command || !Object.hasOwn(expected, command) || positionals.length !== expected[command]) {
    throw new Error(usage);
  }
  const allowed: Record<string, string[]> = {
    base: ['read'],
    keys: ['diff', 'preview'],
    abandon: ['drop'],
    revision: ['merge', 'rebase'],
    'allow-partial': ['merge'],
  };
  for (const [option, commands] of Object.entries(allowed)) {
    if (Object.hasOwn(values, option) && !commands.includes(command))
      throw new Error('Unexpected --' + option + ' for ' + command);
  }
  const { decodeJson, encodeJson } = await import('./cli-json.js');
  function output(value: unknown) {
    console.log(encodeJson(value));
  }
  async function json(path: string) {
    return decodeJson(await readFile(path, 'utf8'));
  }

  const { Lakebranch } = await import('./index.js');
  const token = process.env.ICEBERG_BEARER_TOKEN;
  const catalog = values.catalog
    ? await (
        await import('iceberg-typescript/rest')
      ).RestCatalog.connect(values.catalog, {
        ...(token ? { token } : {}),
        allowLocalFileIO: values['allow-local-files'] === true,
      })
    : undefined;
  const lake = new Lakebranch(values.workspace, catalog ? { catalog } : {});
  if (command === 'list') {
    return output(await lake.list());
  }
  if (command === 'create') {
    return output(await (await lake.create(name!, await json(table!))).check());
  }
  const branch = lake.open(name!);
  const keys = values.keys?.split(',').map((k) => k.trim());
  switch (command) {
    case 'read':
      return output(await (values.base ? branch.readBase(table!) : branch.read(table!)));
    case 'append':
    case 'overwrite':
      await branch[command](table!, await json(file!));
      return output(await branch.diff());
    case 'diff':
      return output(keys ? await branch.changes(table!, keys) : await branch.diff());
    case 'preview': {
      if (!keys) {
        throw new Error('Supply --keys for the preview');
      }
      const preview = await branch.preview(table!, keys);
      if (preview.conflicts.length) {
        process.exitCode = 2;
      }
      return output(preview);
    }
    case 'rebase': {
      if (!values.revision) {
        throw new Error('Supply --revision for the original review');
      }
      const fresh = await branch.rebase(table!, { revision: values.revision, keys: await json(file!) });
      const review = await fresh.check();
      if (!review.ok) {
        process.exitCode = 2;
      }
      return output(review);
    }
    case 'check': {
      const review = await branch.check();
      if (!review.ok) {
        process.exitCode = 2;
      }
      return output(review);
    }
    case 'merge': {
      const options: MergeOptions = { allowPartial: values['allow-partial'] === true };
      if (values.revision !== undefined) {
        options.revision = values.revision;
      }
      return output(await branch.merge(options));
    }
    case 'drop':
      await branch.drop({ abandon: values.abandon === true });
      return output({ dropped: name });
  }
}
export const cli = (args: string[]) =>
  run(args).catch((error: unknown) => {
    if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
      const message = error.message.split('. To specify a positional argument')[0];
      console.error(`lakeflow branch: ${message}\nRun lakeflow branch --help for usage.`);
    } else {
      console.error('lakeflow branch: ' + (error instanceof Error ? error.message : String(error)));
    }
    process.exitCode = 1;
  });
