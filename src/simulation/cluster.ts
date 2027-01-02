import type { Awaitable } from '../connect.js';

interface Event {
  time: number;
  sequence: number;
  priority: number;
  label: string;
  action: () => Awaitable<void>;
}

export interface TraceEntry {
  readonly time: number;
  readonly label: string;
  readonly outcome: 'executed' | 'crashed' | 'partitioned' | 'disk-full' | 'lost-reply';
}

/** A cooperative scheduler. Time advances only between scheduled callbacks. */
export class Simulation {
  private state: number;
  private clock = 0;
  private sequence = 0;
  private running = false;
  private readonly queue: Event[] = [];
  private readonly down = new Set<string>();
  private readonly blocked = new Set<string>();
  private readonly full = new Set<string>();
  private readonly log: TraceEntry[] = [];
  constructor(readonly seed: number = 1) {
    if (!Number.isInteger(seed) || seed < 0 || seed > 0xffffffff) {
      throw new RangeError('Use a uint32 seed');
    }
    this.state = seed;
  }
  get now() {
    return this.clock;
  }
  get trace(): readonly TraceEntry[] {
    return this.log.slice();
  }
  random() {
    this.state = (Math.imul(this.state, 1664525) + 1013904223) >>> 0;
    return this.state / 0x100000000;
  }
  schedule(delay: number, label: string, action: Event['action']) {
    const time = this.clock + delay;
    if (!Number.isSafeInteger(time) || delay < 0 || !label) {
      throw new RangeError('Expected a named event with a nonnegative integer delay');
    }
    this.queue.push({ time, label, action, sequence: this.sequence++, priority: this.random() });
  }
  crash(node: string) {
    this.down.add(node);
  }
  restart(node: string) {
    this.down.delete(node);
  }
  diskFull(node: string, full = true) {
    if (full) {
      this.full.add(node);
    } else {
      this.full.delete(node);
    }
  }
  partition(left: string, right: string, blocked = true) {
    const link = JSON.stringify([left, right].sort());
    if (blocked) {
      this.blocked.add(link);
    } else {
      this.blocked.delete(link);
    }
  }
  /** Model an RPC at delivery time. A lost reply executes its effect first. */
  async request(
    from: string,
    to: string,
    label: string,
    apply: Event['action'],
    options: { write?: boolean; loseReply?: boolean } = {},
  ) {
    let outcome: TraceEntry['outcome'] = 'executed';
    if (this.down.has(from) || this.down.has(to)) {
      outcome = 'crashed';
    } else if (this.blocked.has(JSON.stringify([from, to].sort()))) {
      outcome = 'partitioned';
    } else if (options.write && this.full.has(to)) {
      outcome = 'disk-full';
    } else {
      await apply();
      if (options.loseReply) {
        outcome = 'lost-reply';
      }
    }
    this.log.push({ time: this.clock, label, outcome });
    return outcome;
  }
  async run(maxEvents = 100000) {
    if (this.running) {
      throw new Error('Simulation already running');
    }
    if (!Number.isSafeInteger(maxEvents) || maxEvents < 1) {
      throw new RangeError('Expected a positive event budget');
    }
    this.running = true;
    try {
      while (this.queue.length) {
        if (!maxEvents--) {
          throw new Error('Simulation event budget exhausted');
        }
        this.queue.sort((a, b) => b.time - a.time || b.priority - a.priority || b.sequence - a.sequence);
        const event = this.queue.pop()!;
        this.clock = event.time;
        this.log.push({ time: this.clock, label: event.label, outcome: 'executed' });
        await event.action();
      }
      return this.trace;
    } finally {
      this.running = false;
    }
  }
}
