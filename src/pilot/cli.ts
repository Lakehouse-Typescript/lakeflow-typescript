import { readFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { parseArgs } from 'node:util';
import type { ActionKind } from './index.js';

const help = `Lakepilot • inspect and maintain Iceberg and Delta tables

Usage: lakeflow pilot <command> [options]

  lakeflow pilot plan <iceberg|delta> <directory> [options]
  lakeflow pilot plan iceberg <namespace.table> --catalog URL [options]
  lakeflow pilot apply <plan.json> --action <kind> [--allow-cleanup] [--allow-protocol-change]
  -h, --help     Show this help
  -v, --version  Print the installed version

Example:
  lakeflow pilot plan delta ./orders --min-files 10 > plan.json

Catalog options for plan and apply
  --catalog URL            Iceberg REST endpoint, token from ICEBERG_BEARER_TOKEN
  --allow-local-files      Allow file access for a trusted local catalog
  --metadata-guard         Enable the assert-metadata-location extension for expiration

Planning options
  --min-files N            Compaction threshold (default 5)
  --target-file-size N     Iceberg target bytes (default 134217728)
  --max-rows-per-file N    Delta output row limit (default 100000)
  --max-rewrite-bytes N    Rewrite input ceiling (default 1073741824)
  --cluster-by a,b         Up to four top-level columns
  --analyze                Count Delta rows and nulls when applying stats
  --cleanup                Include retention and cleanup candidates
  --retention-hours N      Minimum age, at least 168 hours
  --retain-last N          Iceberg snapshots to keep (default 2)

Actions
  compact, configure-clustering, cluster, stats, expire, vacuum

Save a plan with shell redirection and review its JSON before applying one action.
Run plan again for each subsequent action.`;

const catalogFlags = {
  catalog: { type: 'string' },
  'allow-local-files': { type: 'boolean' },
  'metadata-guard': { type: 'boolean' },
} as const;

async function connection(values: {
  catalog?: string;
  'allow-local-files'?: boolean;
  'metadata-guard'?: boolean;
}) {
  if (values.catalog === undefined) {
    if (values['allow-local-files'] || values['metadata-guard']) {
      throw new Error('Supply --catalog URL');
    }
    return {};
  }
  const { RestCatalog } = await import('iceberg-typescript/rest');
  const token = process.env.ICEBERG_BEARER_TOKEN;
  return {
    catalog: await RestCatalog.connect(values.catalog, {
      ...(token && { token }),
      allowLocalFileIO: !!values['allow-local-files'],
      ...(values['metadata-guard'] && {
        metadataLocationGuard: (location: string) => ({
          type: 'assert-metadata-location',
          'metadata-location': location,
        }),
      }),
    }),
  };
}

async function main(args: string[]) {
  if (args.length === 0 || args.includes('--help') || args.includes('-h')) {
    return console.log(help);
  }
  if (args.length === 1 && (args[0] === '--version' || args[0] === '-v')) {
    return console.log(createRequire(import.meta.url)('../../package.json').version);
  }
  const command = args.shift();
  const { applyMaintenance, planMaintenance } = await import('./index.js');
  if (command === 'plan') {
    const {
      positionals: [format, path, ...rest],
      values,
    } = parseArgs({
      args,
      allowPositionals: true,
      options: {
        ...catalogFlags,
        'min-files': { type: 'string' },
        'target-file-size': { type: 'string' },
        'max-rows-per-file': { type: 'string' },
        'max-rewrite-bytes': { type: 'string' },
        'cluster-by': { type: 'string' },
        analyze: { type: 'boolean' },
        cleanup: { type: 'boolean' },
        'retention-hours': { type: 'string' },
        'retain-last': { type: 'string' },
      },
    });
    if ((format !== 'iceberg' && format !== 'delta') || !path || rest.length) {
      throw new Error('Use lakeflow pilot plan <iceberg|delta> <directory>');
    }
    if (values.catalog !== undefined && format !== 'iceberg') {
      throw new Error('Use --catalog with Iceberg');
    }
    const namespace = path.split('.');
    const name = namespace.pop()!;
    const plan = await planMaintenance(
      values.catalog === undefined
        ? { format, path }
        : { format: 'iceberg', identifier: { namespace, name } },
      {
        ...(await connection(values)),
        ...(values['min-files'] !== undefined && { minFiles: Number(values['min-files']) }),
        ...(values['target-file-size'] !== undefined && {
          targetFileSizeBytes: Number(values['target-file-size']),
        }),
        ...(values['max-rows-per-file'] !== undefined && {
          maxRowsPerFile: Number(values['max-rows-per-file']),
        }),
        ...(values['max-rewrite-bytes'] !== undefined && {
          maxRewriteBytes: Number(values['max-rewrite-bytes']),
        }),
        ...(values['cluster-by'] !== undefined && {
          clusterBy: values['cluster-by'].split(',').map((k) => k.trim()),
        }),
        ...(values['retention-hours'] !== undefined && { retentionHours: Number(values['retention-hours']) }),
        ...(values['retain-last'] !== undefined && { retainLast: Number(values['retain-last']) }),
        cleanup: !!values.cleanup,
        analyze: !!values.analyze,
      },
    );
    return console.log(JSON.stringify(plan, null, 2));
  }
  if (command === 'apply') {
    const {
      positionals: [file, ...rest],
      values,
    } = parseArgs({
      args,
      allowPositionals: true,
      options: {
        ...catalogFlags,
        action: { type: 'string' },
        'allow-cleanup': { type: 'boolean' },
        'allow-protocol-change': { type: 'boolean' },
      },
    });
    if (!file || rest.length || !values.action) {
      throw new Error('Use lakeflow pilot apply <plan.json> --action <kind>');
    }
    const result = await applyMaintenance(JSON.parse(await readFile(file, 'utf8')), {
      ...(await connection(values)),
      action: values.action as ActionKind,
      allowCleanup: !!values['allow-cleanup'],
      allowProtocolChange: !!values['allow-protocol-change'],
    });
    return console.log(JSON.stringify(result, null, 2));
  }
  throw new Error(`lakeflow pilot: Unknown command '${command}'. Run lakeflow pilot --help for examples.`);
}

export const cli = (args: string[]) =>
  main(args).catch((error: unknown) => {
    console.error(error instanceof Error ? error.message : error);
    process.exitCode = 1;
  });
