export type Action = 'warn' | 'drop' | 'fail';

export interface Expectation<T> {
  name: string;
  test: (row: Readonly<T>) => boolean;
  action: Action;
}

export function expect<T>(
  name: string,
  test: Expectation<T>['test'],
  action: Action = 'warn',
): Expectation<T> {
  if (!name.trim() || !['warn', 'drop', 'fail'].includes(action))
    throw new Error(`Invalid expectation: ${name}`);
  return { name, test, action };
}

export interface Metrics {
  dataset: string;
  evaluated: number;
  written: number;
  dropped: number;
  total: number;
  expectations: { name: string; action: Action; passed: number; failed: number }[];
}

export function validateRows<T extends object>(
  rows: readonly T[],
  checks: readonly Expectation<T>[],
  metrics: Metrics,
): T[] {
  if (!Array.isArray(rows)) throw new Error(`${metrics.dataset} must return an array of rows`);
  const accepted: T[] = [];
  let failure: string | undefined;
  for (const row of rows) {
    if (!row || typeof row !== 'object' || Array.isArray(row))
      throw new Error(`Invalid row in ${metrics.dataset}`);
    metrics.evaluated++;
    let drop = false;
    for (const [index, check] of checks.entries()) {
      const counts = metrics.expectations[index]!;
      const passes = check.test(row);
      if (typeof passes !== 'boolean') throw new Error(`Expected boolean from ${check.name}`);
      if (passes) counts.passed++;
      else {
        counts.failed++;
        if (check.action === 'drop') drop = true;
        if (check.action === 'fail') failure ??= check.name;
      }
    }
    if (drop) metrics.dropped++;
    else accepted.push(row);
  }
  if (failure) throw new Error(`Expectation ${failure} failed on ${metrics.dataset}`);
  metrics.written = accepted.length;
  return accepted;
}
