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
  lakeflow status <module>
  lakeflow resume <module>
  lakeflow verify <module>
  lakeflow doctor <module>
  lakeflow repair <module> --dry-run

  lakeflow checkpoints inspect <file> <pipeline>
  lakeflow diff <left> <right> --keys id
  lakeflow replay <plan|run|check> ...
  lakeflow branch <command> ...
  lakeflow pilot <plan|apply> ...
  lakeflow search query [file]
  lakeflow simulate [module | --scenario delivery] [--seed N] [--seeds N] [--out file]
  lakeflow stress [--workers N] [--rounds N] [--out file]
  lakeflow verify-history <file>
  lakeflow bench [workloads] [--list] [--benchmark]

Use lakeflow <command> --help for module options.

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

const modules = {
  checkpoints: () => import('./checkpoints/cli.js'),
  diff: () => import('./diff/cli.js'),
  replay: () => import('./replay/cli.js'),
  branch: () => import('./branch/cli.js'),
  pilot: () => import('./pilot/cli.js'),
  search: () => import('./search/cli.js'),
};

async function main([command, ...args]: string[]) {
  const [specifier, arg, ...extra] = args;
  if (command && Object.hasOwn(modules, command)) {
    const { cli } = await modules[command as keyof typeof modules]();
    return cli(args);
  }
  if (command && ['simulate', 'stress', 'verify-history'].includes(command)) {
    const { simulationCli } = await import('./simulation/cli.js');
    return simulationCli(command, args);
  }
  if (command === 'bench') {
    const { run } = await import(new URL('../workloads/run.mjs', import.meta.url).href);
    return run(args);
  }
  if (!command || command === '--help' || command === '-h') return console.log(help);
  if (command === '--version' && specifier === undefined)
    return console.log(createRequire(import.meta.url)('../package.json').version);
  const managed = ['status', 'resume', 'verify', 'doctor', 'repair'];
  if (!['plan', 'run', 'history', 'read', ...managed].includes(command))
    throw new Error(`lakeflow: Unknown command '${command}'. Run lakeflow --help for usage.`);
  if (
    !specifier ||
    extra.length ||
    (command === 'plan' && arg !== undefined) ||
    (managed.includes(command) && (command === 'repair' ? arg !== '--dry-run' : arg !== undefined)) ||
    (command === 'run' && arg !== undefined && arg !== '--full-refresh') ||
    (command === 'read' && !arg)
  )
    throw new Error(help);
  const { default: pipeline, publication } = await import(pathToFileURL(resolve(specifier)).href);
  if (!(pipeline instanceof Pipeline)) throw new Error('Expected a default Pipeline export');
  if (publication && publication.pipeline !== pipeline)
    throw new Error('Expected publication for the default pipeline');
  if (command === 'status' && !publication) {
    const update = pipeline.history(1)[0];
    return console.log(
      JSON.stringify(
        { pipeline: pipeline.name, execution: update?.status ?? 'idle', delivery: 'unconfigured', update },
        jsonValue,
        2,
      ),
    );
  }
  if (managed.includes(command) || (publication && command === 'run')) {
    if (!publication) throw new Error('Export a named publication from the pipeline module');
    if (arg === '--full-refresh')
      throw new Error('Use a new publication key and destinations for a full refresh');
    const action = command === 'repair' || command === 'doctor' ? 'diagnose' : command;
    const report = await publication[action]();
    console.log(JSON.stringify(report, jsonValue, 2));
    if (report.ok === false) process.exitCode = 1;
    return;
  }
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
