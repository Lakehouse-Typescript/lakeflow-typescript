import { capture } from './value.js';
import { checkLatest, type CheckReport, type LatestModel } from './check.js';
import type { ReplayPlan, RestartStep, Step, WriteStep } from './plan.js';

export type Awaitable<T> = T | PromiseLike<T>;

export interface ReplayAdapter<T> {
  /** Return after the write has reached the durability boundary under test. */
  apply(event: T, attempt: WriteStep): Awaitable<unknown>;
  restart?(step: RestartStep): Awaitable<unknown>;
  read(): Awaitable<Iterable<T> | AsyncIterable<T>>;
}

export type HistoryEntry = {
  readonly sequence: number;
  readonly step: Step;
  readonly phase: 'invoke' | 'ack' | 'lost' | 'restarted' | 'error';
  readonly message?: string;
};

export interface HistoryCheck {
  readonly ok: boolean;
  readonly checked: number;
  readonly error?: string;
}

export interface RunOptions {
  readonly signal?: AbortSignal;
  /** Flush the invocation before sending a write, then record its observed outcome. */
  readonly onHistory?: (entry: HistoryEntry) => Awaitable<void>;
}

export interface ReplayReport<T> extends CheckReport<T> {
  readonly seed: number;
  readonly history: readonly HistoryEntry[];
  readonly rows: readonly T[];
  readonly writes: number;
  readonly retries: number;
  readonly duplicates: number;
  readonly lostAcks: number;
  readonly restarts: number;
}

function same(a: Step, b: Step): boolean {
  if (!a || a.type !== b.type || a.index !== b.index) {
    return false;
  }
  return (
    a.type === 'restart' ||
    (b.type === 'write' && a.attempt === b.attempt && a.kind === b.kind && a.loseAck === b.loseAck)
  );
}

function result(step: Step) {
  return step.type === 'restart' ? 'restarted' : step.loseAck ? 'lost' : 'ack';
}

/** Validate a recorded sequence against its plan, including the final completion. */
export function checkHistory(
  plan: ReplayPlan<unknown>,
  history: readonly HistoryEntry[],
  skippedSteps = 0,
): HistoryCheck {
  if (!Number.isSafeInteger(skippedSteps) || skippedSteps < 0 || skippedSteps > plan.steps.length) {
    throw new RangeError('Expected a valid number of skipped plan steps');
  }
  for (let i = 0; i < plan.steps.length - skippedSteps; ++i) {
    const step = plan.steps[skippedSteps + i]!;
    for (const part of [0, 1]) {
      const sequence = 2 * i + part;
      const entry = history[sequence];
      const phase = part === 0 ? 'invoke' : result(step);
      if (!entry || entry.sequence !== sequence || entry.phase !== phase || !same(entry.step, step)) {
        return { ok: false, checked: sequence, error: 'Expected ' + phase + ' at history entry ' + sequence };
      }
    }
  }
  const checked = (plan.steps.length - skippedSteps) * 2;
  return checked === history.length
    ? { ok: true, checked }
    : { ok: false, checked, error: 'Unexpected history after entry ' + checked };
}

export class ReplayError extends Error {
  readonly history: readonly HistoryEntry[];
  constructor(message: string, cause: unknown, history: readonly HistoryEntry[]) {
    super(message, { cause });
    this.name = 'ReplayError';
    this.history = history;
  }
}

/** Sequential fault injection. The latest-state checker uses the original input, never the sink's output. */
export async function runReplay<T>(
  plan: ReplayPlan<T>,
  adapter: ReplayAdapter<T>,
  model: LatestModel<T>,
  options: RunOptions = {},
): Promise<ReplayReport<T>> {
  if (!adapter.restart && plan.steps.some((s) => s.type === 'restart')) {
    throw new TypeError('Supply adapter.restart or set restartRate to zero');
  }
  const history: HistoryEntry[] = [];
  const record = (step: Step, phase: HistoryEntry['phase'], message?: string) => {
    const entry: HistoryEntry = Object.freeze({
      sequence: history.length,
      step,
      phase,
      ...(message === undefined ? {} : { message }),
    });
    history.push(entry);
    return options.onHistory?.(entry);
  };
  let writes = 0,
    retries = 0,
    duplicates = 0,
    lostAcks = 0,
    restarts = 0;
  for (const step of plan.steps) {
    options.signal?.throwIfAborted();
    await record(step, 'invoke');
    try {
      if (step.type === 'restart') {
        await adapter.restart!(step);
        restarts++;
      } else {
        await adapter.apply(capture(plan.events[step.index]!), step);
        writes++;
        if (step.kind === 'retry') {
          retries++;
        }
        if (step.kind === 'duplicate') {
          duplicates++;
        }
        if (step.loseAck) {
          lostAcks++;
        }
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      await record(step, 'error', message);
      throw new ReplayError(
        'Failed ' + step.type + ' for source index ' + step.index + ': ' + message,
        error,
        history,
      );
    }
    await record(step, result(step));
  }
  options.signal?.throwIfAborted();
  const rows: T[] = [];
  try {
    for await (const row of await adapter.read()) {
      options.signal?.throwIfAborted();
      rows.push(capture(row));
    }
  } catch (error) {
    options.signal?.throwIfAborted();
    throw new ReplayError('Failed to read the final snapshot', error, history);
  }
  const report = checkLatest(plan.events, rows, model);
  return {
    ...report,
    seed: plan.options.seed,
    history,
    rows,
    writes,
    retries,
    duplicates,
    lostAcks,
    restarts,
  };
}
