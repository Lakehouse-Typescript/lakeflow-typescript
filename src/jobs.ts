import { setTimeout as delay } from 'node:timers/promises';
import type { Awaitable } from './connect.js';
import { planSteps } from './graph.js';

export type TaskStatus = 'succeeded' | 'failed' | 'skipped';
export interface TaskResult {
  status: TaskStatus;
  attempts: number;
  output?: unknown;
  error?: unknown;
}
export interface TaskContext {
  attempt: number;
  upstream: ReadonlyMap<string, TaskResult>;
}
export interface Task {
  name: string;
  dependsOn?: readonly string[];
  retries?: number;
  retryDelayMs?: number;
  runIf?: 'allSucceeded' | 'allDone' | 'anyFailed';
  run: (context: TaskContext) => Awaitable<unknown>;
}
export interface JobResult {
  status: 'succeeded' | 'failed';
  tasks: ReadonlyMap<string, TaskResult>;
}

async function execute(task: Task, upstream: Map<string, TaskResult>): Promise<TaskResult> {
  const results = [...upstream.values()];
  const ready =
    task.runIf === 'allDone' ||
    (task.runIf === 'anyFailed'
      ? results.some((t) => t.status === 'failed')
      : results.every((t) => t.status === 'succeeded'));
  if (!ready) return { status: 'skipped', attempts: 0 };
  for (let attempt = 1; ; attempt++) {
    try {
      const output = await task.run({ attempt, upstream });
      return { status: 'succeeded', attempts: attempt, output };
    } catch (error) {
      if (attempt > (task.retries ?? 0)) return { status: 'failed', attempts: attempt, error };
      if (task.retryDelayMs) await delay(task.retryDelayMs);
    }
  }
}

/** A failed task blocks its dependents while other branches keep running. */
export async function runJob(tasks: readonly Task[], { concurrency = 4 } = {}): Promise<JobResult> {
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) throw new Error('Expected positive concurrency');
  if (!tasks.length) throw new Error('Empty job');
  const plan = planSteps(tasks.map((t) => ({ ...t, dependencies: [...(t.dependsOn ?? [])] })));
  for (const task of plan) {
    for (const value of [task.retries ?? 0, task.retryDelayMs ?? 0]) {
      if (!Number.isSafeInteger(value) || value < 0) throw new Error(`Invalid retry policy: ${task.name}`);
    }
    if (!['allSucceeded', 'allDone', 'anyFailed'].includes(task.runIf ?? 'allSucceeded')) {
      throw new Error(`Invalid run condition: ${task.name}`);
    }
  }
  // Each completed task releases its own dependents once, even in a long chain.
  const ready: typeof plan = [];
  const dependents = new Map<string, { task: (typeof plan)[number]; remaining: number }[]>();
  for (const task of plan) {
    if (!task.dependencies.length) ready.push(task);
    const pending = { task, remaining: task.dependencies.length };
    for (const name of task.dependencies) {
      const list = dependents.get(name);
      if (list) list.push(pending);
      else dependents.set(name, [pending]);
    }
  }
  const results = new Map<string, TaskResult>();
  await new Promise<void>((resolve, reject) => {
    let active = 0,
      next = 0;
    function schedule() {
      while (active < concurrency && next < ready.length) {
        const task = ready[next++]!;
        const upstream = new Map(task.dependencies.map((name) => [name, results.get(name)!]));
        active++;
        execute(task, upstream)
          .then((result) => {
            active--;
            results.set(task.name, Object.freeze(result));
            for (const pending of dependents.get(task.name) ?? [])
              if (--pending.remaining === 0) ready.push(pending.task);
            if (results.size === plan.length) resolve();
            else schedule();
          })
          .catch(reject);
      }
    }
    schedule();
  });
  return {
    status: [...results.values()].some((t) => t.status === 'failed') ? 'failed' : 'succeeded',
    tasks: results,
  };
}
