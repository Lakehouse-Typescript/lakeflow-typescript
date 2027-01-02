import { publicationId, publishRows, type PublicationWriter } from './publish.js';
import { randomUUID } from 'node:crypto';
import {
  changes,
  snapshot,
  validateCdc,
  type ChangeOptions,
  type ChangeCursor,
  type KeyHistory,
  type Snapshot,
  type Sequence,
  type SnapshotOptions,
  type Versioned,
} from './cdc.js';
import { Checkpoint, type State, type Update } from './checkpoint.js';
import type { PendingChanges } from './keyed.js';
import { pageSize, positiveSize } from './tables.js';
import type { Awaitable, Connector } from './connect.js';
import { checkAccumulator, groupedAggregate } from './grouped.js';
import { checkName, planSteps } from './graph.js';
import { validateRows, type Expectation, type Metrics } from './quality.js';
import { pollView, type IncrementalView } from './incremental.js';

type Kind =
  | 'source'
  | 'streamingTable'
  | 'aggregate'
  | 'aggregateByKey'
  | 'materializedView'
  | 'incrementalView'
  | 'temporaryView'
  | 'autoCdc'
  | 'autoCdcFromSnapshot';
export interface Dataset<T extends object = object, K extends Kind = Kind> {
  readonly name: string;
  readonly kind: K;
  readonly __row?: T;
}
export type Stream<T extends object> = Dataset<T, 'source' | 'streamingTable'>;
type Inputs<D extends readonly Dataset[]> = {
  -readonly [I in keyof D]: D[I] extends Dataset<infer T> ? readonly T[] : never;
};
type Transform<I, O> = (rows: readonly I[]) => Awaitable<readonly O[]>;
export interface TableOptions<T> {
  expectations?: readonly Expectation<T>[];
}
export interface BatchOptions {
  batchSize?: number;
}
export interface ScanOptions extends BatchOptions {
  offset?: number;
  limit?: number;
}

export interface PipelineOptions {
  checkpoint?: string;
  /** Increment after changing callback semantics to require a replay. */
  revision?: string;
}
export interface PlanStep {
  name: string;
  kind: Kind;
  dependencies: string[];
  flows: { name: string; source: string; once: boolean }[];
  expectations: Pick<Expectation<object>, 'name' | 'action'>[];
}
interface Flow {
  name: string;
  source: string;
  once: boolean;
  batchSize: number;
  transform: Transform<object, object>;
}
interface Node {
  handle: Dataset;
  name: string;
  dependencies: string[];
  flows: Flow[];
  checks: readonly Expectation<object>[];
  settings: object;
  evaluate: (state: State, metrics: Metrics) => Awaitable<readonly object[] | PendingChanges | undefined>;
}

// Methods on a settings object can read declared fields through `this`.
// Class methods keep their original receiver so private fields remain accessible.
function callbackReceiver(options: object, settings: object): object {
  const prototype = Object.getPrototypeOf(options);
  if (prototype !== Object.prototype && prototype !== null) return options;
  return Object.create(prototype, {
    ...Object.getOwnPropertyDescriptors(options),
    ...Object.getOwnPropertyDescriptors(settings),
  });
}

export class Pipeline {
  readonly name: string;
  private readonly store: Checkpoint;
  private readonly revision: string;
  private readonly identities = new Map<string, (cursor: unknown) => string>();
  private readonly nodes = new Map<string, Node>();
  private readonly flowNames = new Set<string>();
  private running = false;

  constructor(name: string, options: PipelineOptions = {}) {
    checkName(name);
    this.name = name;
    this.store = new Checkpoint(name, options.checkpoint);
    this.revision = options.revision ?? '1';
  }

  private node(dataset: Dataset): Node {
    const node = this.nodes.get(dataset.name);
    if (!node || node.handle !== dataset) throw new Error(`Unknown dataset: ${dataset.name}`);
    return node;
  }

  private add<T extends object, K extends Kind>(
    name: string,
    kind: K,
    inputs: readonly Dataset[],
    evaluate: Node['evaluate'],
    options: TableOptions<T> = {},
    settings: object = {},
  ): Dataset<T, K> {
    if (this.running) throw new Error('Pipeline already running');
    checkName(name);
    if (this.nodes.has(name)) throw new Error(`Duplicate dataset: ${name}`);
    const checks = (options.expectations ?? []).map((rule) => ({ ...rule }));
    if (new Set(checks.map((rule) => rule.name)).size !== checks.length)
      throw new Error(`Duplicate expectation on ${name}`);
    for (const rule of checks) {
      checkName(rule.name);
      if (!['warn', 'drop', 'fail'].includes(rule.action))
        throw new Error(`Invalid expectation action: ${rule.action}`);
    }
    const handle = Object.freeze({ name, kind });
    this.nodes.set(name, {
      name,
      handle,
      checks: checks as Expectation<object>[],
      settings,
      flows: [],
      evaluate,
      dependencies: inputs.map((input) => this.node(input).name),
    });
    return handle;
  }

  connect<T extends object, C>(name: string, connector: Connector<T, C>, options?: TableOptions<T>) {
    checkName(connector.id);
    const source = this.add(
      name,
      'source',
      [],
      async (state, metrics) => {
        const cursor = state.cursors.get(name) as C | undefined;
        if (connector.openChanges && !state.tables.pending.has(name)) {
          const stage = this.store.staging(state);
          if (stage) {
            const definition = state.definitions.get('dataset:' + name)!;
            const refresh = Boolean(state.fullRefresh);
            const feed = await connector.openChanges(
              cursor,
              stage.pendingEnd(name, definition, cursor, refresh),
            );
            await stage.ingest(
              name,
              definition,
              cursor,
              feed,
              state.tables,
              this.nodes.get(name)!.checks,
              metrics,
              refresh,
            );
            state.cursors.set(name, structuredClone(feed.cursor));
            if (feed.hasMore) state.hasMore = true;
            return;
          }
        }
        const batch = await connector.read(cursor);
        if (batch.cursor === undefined) throw new Error(`Missing cursor for ${name}`);
        state.cursors.set(name, structuredClone(batch.cursor));
        if (batch.hasMore) state.hasMore = true;
        return batch.rows;
      },
      options,
      { connector: connector.id },
    );
    const identify = connector.snapshot?.bind(connector);
    if (identify) this.identities.set(name, (cursor) => identify(cursor as C));
    return source;
  }

  /** The exact version of the connected source in the last successful update. */
  snapshot(source: Dataset<object, 'source'>): string {
    const state = this.streamState(source);
    const identify = this.identities.get(source.name);
    if (!identify || !state.cursors.has(source.name))
      throw new Error('Expected a versioned source with a committed cursor');
    return identify(state.cursors.get(source.name));
  }

  createStreamingTable<T extends object>(name: string, options?: TableOptions<T>) {
    return this.add(
      name,
      'streamingTable',
      [],
      async (state) => {
        const result: object[] = [];
        // One-time backfills retain their original end even if input grows while they drain.
        const cutoffs =
          (state.cursors.get(name) as Map<string, number> | undefined) ?? new Map<string, number>();
        for (const flow of this.nodes.get(name)!.flows) {
          const length = cutoffs.get(flow.name) ?? state.tables.size(flow.source);
          const offset = state.offsets.get(flow.name);
          if (flow.once ? offset !== undefined && !cutoffs.has(flow.name) : (offset ?? 0) === length)
            continue;
          const end = Math.min(length, (offset ?? 0) + flow.batchSize);
          const batch = await flow.transform(state.tables.slice(flow.source, offset ?? 0, end));
          if (!Array.isArray(batch)) throw new Error(`Flow ${flow.name} must return an array`);
          for (const row of batch) result.push(row);
          state.offsets.set(flow.name, end);
          if (end < length) {
            state.hasMore = true;
            if (flow.once) cutoffs.set(flow.name, length);
          } else cutoffs.delete(flow.name);
        }
        if (cutoffs.size) state.cursors.set(name, cutoffs);
        else state.cursors.delete(name);
        return result;
      },
      options,
    );
  }

  appendFlow<I extends object, O extends object>(
    name: string,
    target: Dataset<O, 'streamingTable'>,
    source: Stream<I>,
    transform: Transform<I, NoInfer<O>>,
    options: BatchOptions & { once?: boolean } = {},
  ) {
    if (this.running) throw new Error('Pipeline already running');
    checkName(name);
    if (this.flowNames.has(name)) throw new Error(`Duplicate flow: ${name}`);
    const node = this.node(target);
    if (node.handle.kind !== 'streamingTable')
      throw new Error('Append flows require a streaming table target');
    this.assertStream(source);
    const batchSize = positiveSize(options.batchSize ?? Number.MAX_SAFE_INTEGER);
    this.flowNames.add(name);
    if (!node.dependencies.includes(source.name)) node.dependencies.push(source.name);
    node.flows.push({
      name,
      source: source.name,
      once: options.once ?? false,
      batchSize,
      transform: (rows) => transform(rows as I[]),
    });
  }

  private assertStream(source: Dataset) {
    this.node(source);
    if (source.kind !== 'source' && source.kind !== 'streamingTable')
      throw new Error(`Expected an append-only stream: ${source.name}`);
  }

  streamingTable<I extends object, O extends object>(
    name: string,
    source: Stream<I>,
    transform: Transform<I, O>,
    options?: TableOptions<O> & BatchOptions,
  ) {
    this.assertStream(source);
    if (this.flowNames.has(name)) throw new Error(`Duplicate flow: ${name}`);
    const batchSize = positiveSize(options?.batchSize ?? Number.MAX_SAFE_INTEGER);
    const target = this.createStreamingTable<O>(name, options);
    this.appendFlow(name, target, source, transform, { batchSize });
    return target;
  }

  /** Fold new stream rows into one durable accumulator. Backfills read bounded slices. */
  aggregate<I extends object, A extends object>(
    name: string,
    source: Stream<I>,
    initial: A,
    reduce: (accumulator: A, row: Readonly<I>) => A,
    options: BatchOptions = {},
  ) {
    this.assertStream(source);
    const seed = structuredClone(initial);
    const size = positiveSize(options.batchSize ?? pageSize);
    return this.add<A, 'aggregate'>(name, 'aggregate', [source], (state) => {
      const offset = (state.cursors.get(name) as number | undefined) ?? 0;
      const length = state.tables.size(source.name);
      let accumulator = state.tables.lengths.has(name)
        ? (state.tables.slice(name)[0] as A)
        : structuredClone(seed);
      for (let start = offset; start < length; start += size) {
        const batch = state.tables.slice(source.name, start, Math.min(length, start + size)) as I[];
        for (const row of batch) accumulator = reduce(accumulator, row);
      }
      state.cursors.set(name, length);
      return [accumulator];
    });
  }

  /** Reduce new rows by key and persist only groups touched in this update. */
  aggregateByKey<I extends object, K extends Extract<keyof I, string>, A extends object>(
    name: string,
    source: Stream<I>,
    keys: readonly K[],
    initial: A,
    reduce: (accumulator: A, row: Readonly<I>) => A,
    options: BatchOptions = {},
  ) {
    this.assertStream(source);
    const fields = [...keys];
    if (!fields.length || new Set(fields).size !== fields.length)
      throw new Error('Grouping requires distinct keys');
    for (const field of fields) checkName(field);
    checkAccumulator(initial, fields, name);
    const seed = structuredClone(initial);
    const size = positiveSize(options.batchSize ?? pageSize);
    return this.add<Pick<I, K> & A, 'aggregateByKey'>(
      name,
      'aggregateByKey',
      [source],
      (state, metrics) => {
        const count = state.tables.size(source.name) - ((state.cursors.get(name) as number | undefined) ?? 0);
        if (count > size) this.store.staging(state);
        return groupedAggregate(state, metrics, source.name, fields, seed, reduce, size);
      },
      {},
      { keys: fields },
    );
  }

  materializedView<const D extends readonly Dataset[], T extends object>(
    name: string,
    inputs: D,
    query: (...rows: Inputs<D>) => Awaitable<readonly T[]>,
    options?: TableOptions<T>,
  ) {
    return this.view(name, 'materializedView', inputs, query, options);
  }

  /** Consume keyed replacements and acknowledge their cursor with the pipeline checkpoint. */
  incrementalView<T extends object, C>(name: string, view: IncrementalView<T, C>, options?: TableOptions<T>) {
    checkName(view.id);
    return this.add<T, 'incrementalView'>(
      name,
      'incrementalView',
      [],
      (state, metrics) => pollView(view, state, metrics, this.nodes.get(name)!.checks),
      options,
      { view: view.id },
    );
  }

  temporaryView<const D extends readonly Dataset[], T extends object>(
    name: string,
    inputs: D,
    query: (...rows: Inputs<D>) => Awaitable<readonly T[]>,
  ) {
    return this.view(name, 'temporaryView', inputs, query);
  }

  private view<
    const D extends readonly Dataset[],
    T extends object,
    K extends 'temporaryView' | 'materializedView',
  >(
    name: string,
    kind: K,
    inputs: D,
    query: (...rows: Inputs<D>) => Awaitable<readonly T[]>,
    options?: TableOptions<T>,
  ) {
    const refs = [...inputs];
    return this.add(
      name,
      kind,
      refs,
      (state) => {
        const rows = refs.map((input) => state.tables.slice(input.name)) as Inputs<D>;
        return query(...rows);
      },
      options,
    );
  }

  autoCdc<
    T extends object,
    const S extends Sequence,
    E extends Extract<keyof T, string> = never,
    const M extends 1 | 2 = 1,
  >(name: string, source: Stream<T>, options: ChangeOptions<T, S, E> & { storedAs?: M }) {
    this.assertStream(source);
    // Keep evaluation and the checkpoint definition on the same declared keys and rules.
    const {
      keys: inputKeys,
      except: excluded,
      storedAs = 1,
      ignoreNullUpdates,
      sequenceBy,
      applyAsDeletes,
    } = options;
    const keys = Object.freeze([...inputKeys]);
    const except = excluded && Object.freeze([...excluded]);
    validateCdc(keys, storedAs, except);
    const settings = { keys, except, storedAs, ignoreNullUpdates };
    const receiver = callbackReceiver(options, settings);
    const declared: ChangeOptions<T, S, E> = {
      keys,
      storedAs,
      sequenceBy: sequenceBy.bind(receiver),
      ...(applyAsDeletes && { applyAsDeletes: applyAsDeletes.bind(receiver) }),
      ...(except && { except }),
      ...(ignoreNullUpdates !== undefined && { ignoreNullUpdates }),
    };
    type Row = M extends 2 ? Versioned<Omit<T, E>, S> : Omit<T, E>;
    return this.add<Row, 'autoCdc'>(
      name,
      'autoCdc',
      [source],
      (state) => {
        const previous = state.cursors.get(name) as ChangeCursor | undefined;
        const offset = previous?.groups ? 0 : (previous?.offset ?? 0);
        const length = state.tables.size(source.name);
        if (state.stage && !previous?.groups && length - offset > pageSize) {
          const groups = state.stage.groups(name);
          let total = state.tables.lengths.get(name) ?? 0;
          let written = 0;
          let position = previous;
          for (let start = offset; start < length; start += pageSize) {
            const rows = state.tables.slice(source.name, start, Math.min(length, start + pageSize)) as T[];
            const result = changes(rows, declared, position, total, (keys) => {
              const wanted = [...keys];
              const prior = offset ? state.tables.keyed.history(name, wanted) : new Map<string, KeyHistory>();
              for (const key of wanted) {
                const updated = groups.get(key);
                if (updated) {
                  prior.set(key, updated);
                  written -= updated.count;
                }
              }
              return prior;
            });
            for (const [key, group] of result.batch.groups) groups.set(key, group);
            position = result.cursor;
            written += result.batch.written;
            total = result.batch.total;
          }
          state.cursors.set(name, position);
          return { start: offset, groups, written, total };
        }
        const { cursor, batch } = changes(
          state.tables.slice(source.name, offset) as T[],
          declared,
          previous,
          state.tables.lengths.get(name) ?? 0,
          (keys) => state.tables.keyed.history(name, keys),
        );
        state.cursors.set(name, cursor);
        return batch;
      },
      {},
      settings,
    );
  }

  autoCdcFromSnapshot<T extends object, const S extends Sequence, const M extends 1 | 2 = 1>(
    name: string,
    source: Dataset<T>,
    options: SnapshotOptions<T, S> & { storedAs?: M },
  ) {
    const keys = Object.freeze([...options.keys]);
    const { storedAs = 1 } = options;
    validateCdc(keys, storedAs);
    const settings = { keys, storedAs };
    const version = options.version.bind(callbackReceiver(options, settings));
    type Row = M extends 2 ? Versioned<T, S> : T;
    return this.add<Row, 'autoCdcFromSnapshot'>(
      name,
      'autoCdcFromSnapshot',
      [source],
      (state) => {
        const result = snapshot(
          state.tables.slice(source.name),
          keys,
          version(),
          storedAs,
          state.cursors.get(name) as Snapshot | undefined,
        );
        state.cursors.set(name, result.cursor);
        return result.output;
      },
      {},
      settings,
    );
  }

  plan(): PlanStep[] {
    if (!this.nodes.size) throw new Error('Empty pipeline');
    return this.buildPlan(this.nodes.values());
  }

  private buildPlan(nodes: Iterable<Node>): PlanStep[] {
    return planSteps(nodes).map((node) => {
      if (node.handle.kind === 'streamingTable' && !node.flows.length)
        throw new Error(`Missing flow for ${node.name}`);
      return {
        name: node.name,
        kind: node.handle.kind,
        dependencies: [...node.dependencies],
        flows: node.flows.map(({ name, source, once }) => ({ name, source, once })),
        expectations: node.checks.map(({ name, action }) => ({ name, action })),
      };
    });
  }

  private checkPlan(plan: PlanStep[], state: State, mode: 'run' | 'deliver') {
    const definitions = new Map<string, string>();
    for (const step of plan) {
      const { flows, dependencies, ...rest } = step;
      const settings = this.nodes.get(step.name)!.settings;
      definitions.set(
        'dataset:' + step.name,
        JSON.stringify([this.revision, rest, settings, flows.length ? [] : dependencies]),
      );
      for (const flow of flows) definitions.set('flow:' + flow.name, JSON.stringify([step.name, flow]));
    }
    for (const [key, value] of state.definitions) {
      if (mode === 'deliver' && !definitions.has(key)) {
        // A worker can omit unrelated branches. Every committed flow into its tables still matters.
        if (!key.startsWith('flow:')) continue;
        const [target] = JSON.parse(value) as [string, unknown];
        if (!definitions.has('dataset:' + target)) continue;
      }
      if (definitions.get(key) !== value)
        throw new Error(`Definition changed for ${key}. Use a full refresh.`);
    }
    if (mode === 'run') state.definitions = definitions;
  }

  async run({ fullRefresh = false } = {}): Promise<Update> {
    if (this.running) throw new Error('Pipeline already running');
    this.running = true;
    try {
      const state = this.store.load(fullRefresh ? 'refresh' : 'run');
      const baseVersion = state.version;
      const event: Update = {
        id: randomUUID(),
        pipeline: this.name,
        status: 'completed',
        version: baseVersion,
        fullRefresh,
        startedAt: new Date().toISOString(),
        finishedAt: '',
        metrics: [],
      };
      try {
        const plan = this.plan();
        this.checkPlan(plan, state, 'run');
        for (const { name, kind, expectations } of plan) {
          const node = this.nodes.get(name)!;
          const metrics: Metrics = {
            dataset: name,
            evaluated: 0,
            written: 0,
            dropped: 0,
            total: 0,
            expectations: expectations.map((rule) => ({ ...rule, passed: 0, failed: 0 })),
          };
          event.metrics.push(metrics);
          const result = await node.evaluate(state, metrics);
          if (result === undefined && state.tables.staged.has(name)) continue;
          if (kind === 'autoCdc' || kind === 'aggregateByKey' || kind === 'incrementalView') {
            const batch = result as PendingChanges;
            state.tables.writeChanges(name, batch);
            if (kind === 'autoCdc') metrics.evaluated = batch.written;
            metrics.written = batch.written;
            metrics.total = batch.total;
            continue;
          }
          const rows = validateRows(structuredClone(result as readonly object[]), node.checks, metrics);
          const append = kind === 'source' || kind === 'streamingTable';
          metrics.total = state.tables.write(name, rows, append);
        }
        for (const step of plan) if (step.kind === 'temporaryView') state.tables.discard(step.name);
        if (state.hasMore) event.hasMore = true;
        state.version++;
        event.version = state.version;
        event.finishedAt = new Date().toISOString();
        this.store.save(event, state);
        return event;
      } catch (error) {
        event.status = 'failed';
        event.version = baseVersion;
        event.error = error instanceof Error ? error.message : String(error);
        event.finishedAt = new Date().toISOString();
        this.store.save(event);
        throw error;
      } finally {
        state.stage?.db.close();
      }
    } finally {
      this.running = false;
    }
  }

  private streamState(source: Stream<object>) {
    this.assertStream(source);
    const state = this.store.load();
    state.tables.size(source.name);
    const upstream = new Set([this.node(source)]);
    for (const node of upstream) {
      for (const dependency of node.dependencies) upstream.add(this.nodes.get(dependency)!);
    }
    this.checkPlan(this.buildPlan(upstream), state, 'deliver');
    return state;
  }

  /** Inspect a committed stream without materializing its rows or claiming a writer. */
  publicationState(source: Stream<object>) {
    const state = this.streamState(source);
    return {
      source: publicationId(this.name, source.name, state),
      version: state.version,
      length: state.tables.size(source.name),
    };
  }

  /** Pass the stream generation as the source when opening a checkpoint writer. */
  publicationSource(source: Stream<object>): string {
    return this.publicationState(source).source;
  }

  /** Resume a durable multi-destination publication using the writer's single progress ledger. */
  async publish<T extends object, D>(
    source: Stream<T>,
    writer: PublicationWriter<D>,
    write: (rows: readonly T[], delivery: D) => string | PromiseLike<string>,
    options: BatchOptions = {},
  ): Promise<number> {
    if (this.running) throw new Error('Pipeline already running');
    this.running = true;
    try {
      return await publishRows(
        this.name,
        source.name,
        this.streamState(source),
        writer,
        write,
        positiveSize(options.batchSize ?? pageSize),
      );
    } finally {
      this.running = false;
    }
  }

  /** Deliver committed stream rows at least once. Acknowledge only after the destination succeeds. */
  async deliver<T extends object>(
    name: string,
    source: Stream<T>,
    write: (batch: readonly T[]) => Awaitable<unknown>,
    options: BatchOptions = {},
  ): Promise<number> {
    if (this.running) throw new Error('Pipeline already running');
    checkName(name);
    this.running = true;
    try {
      const state = this.streamState(source);
      const length = state.tables.size(source.name);
      const size = positiveSize(options.batchSize ?? Number.MAX_SAFE_INTEGER);
      const sink = JSON.stringify([source.name, name]);
      const offset = this.store.position(sink);
      if (offset > length) throw new Error('Checkpoint changed during delivery. Retry the batch.');
      for (let start = offset; start < length; start += size) {
        const end = Math.min(length, start + size);
        await write(state.tables.slice(source.name, start, end) as T[]);
        this.store.acknowledge(sink, start, end, state.version);
      }
      return length - offset;
    } finally {
      this.running = false;
    }
  }

  read<T extends object>(dataset: Dataset<T>): T[];
  read(dataset: string): object[];
  read(dataset: Dataset | string): object[] {
    const name = typeof dataset === 'string' ? dataset : this.node(dataset).name;
    return this.store.load().tables.slice(name);
  }

  /** Yield individual records from the same paged snapshot as scan(). */
  rows<T extends object>(dataset: Dataset<T>, options?: ScanOptions): Generator<T>;
  rows(dataset: string, options?: ScanOptions): Generator<object>;
  *rows(dataset: Dataset | string, options?: ScanOptions): Generator<object> {
    for (const batch of this.scan(dataset, options)) yield* batch;
  }

  /** Read one committed version in detached batches. A concurrent commit invalidates the scan. */
  scan<T extends object>(dataset: Dataset<T>, options?: ScanOptions): Generator<T[]>;
  scan(dataset: Dataset | string, options?: ScanOptions): Generator<object[]>;
  *scan(
    dataset: Dataset | string,
    { offset = 0, limit = Number.MAX_SAFE_INTEGER, batchSize = pageSize }: ScanOptions = {},
  ): Generator<object[]> {
    const name = typeof dataset === 'string' ? dataset : this.node(dataset).name;
    positiveSize(batchSize);
    if (![offset, limit].every((n) => Number.isSafeInteger(n) && n >= 0))
      throw new RangeError('Expected nonnegative offset and limit');
    const { tables } = this.store.load();
    const end = Math.min(tables.size(name), offset + limit);
    for (let start = offset; start < end; start += batchSize) {
      yield tables.slice(name, start, Math.min(end, start + batchSize));
    }
  }

  history(limit = 20): Update[] {
    return this.store.history(limit);
  }
}
