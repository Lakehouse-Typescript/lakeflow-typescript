#!/usr/bin/env node
import { createRequire } from 'node:module';
import { once } from 'node:events';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { Pipeline } from './pipeline.js';

const help = `Usage: lakeflow <command> [arguments]

  lakeflow plan <module>
  lakeflow run <module> [--full-refresh]
  lakeflow read <module> <dataset>
  lakeflow history <module> [limit]

  -h, --help  Show this help
  --version   Print the installed version

Example:
  lakeflow plan ./examples/files.mjs

Use a module with a default Pipeline export and a checkpoint path for persistent runs.`;

const jsonValue = (_key: string, value: unknown) => (typeof value === 'bigint' ? String(value) : value);

async function printTable(pipeline: Pipeline, name: string) {
  let first = true;
  for (const rows of pipeline.scan(name)) {
    const chunk = (first ? '[\n' : ',\n') + rows.map((row) => JSON.stringify(row, jsonValue)).join(',\n');
    if (!process.stdout.write(chunk)) await once(process.stdout, 'drain');
    first = false;
  }
  console.log(first ? '[]' : '\n]');
}

async function main([command, specifier, arg, ...extra]: string[]) {
  if (!command || command === '--help' || command === '-h') return console.log(help);
  if (command === '--version' && specifier === undefined)
    return console.log(createRequire(import.meta.url)('../package.json').version);
  if (!['plan', 'run', 'history', 'read'].includes(command))
    throw new Error(`lakeflow: Unknown command '${command}'. Run lakeflow --help for usage.`);
  if (
    !specifier ||
    extra.length ||
    (command === 'plan' && arg !== undefined) ||
    (command === 'run' && arg !== undefined && arg !== '--full-refresh') ||
    (command === 'read' && !arg)
  )
    throw new Error(help);
  const { default: pipeline } = await import(pathToFileURL(resolve(specifier)).href);
  if (!(pipeline instanceof Pipeline)) throw new Error('Expected a default Pipeline export');
  let result: unknown;
  switch (command) {
    case 'plan':
      result = pipeline.plan();
      break;
    case 'run':
      result = await pipeline.run({ fullRefresh: arg === '--full-refresh' });
      break;
    case 'read':
      return printTable(pipeline, arg!);
    case 'history':
      result = pipeline.history(arg === undefined ? 20 : Number(arg));
      break;
  }
  console.log(JSON.stringify(result, jsonValue, 2));
}

main(process.argv.slice(2)).catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
