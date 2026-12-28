export interface Step {
  name: string;
  dependencies: readonly string[];
}

// SQLite binds text as UTF-8. An unpaired surrogate would alias a literal U+FFFD.
export function checkUnicode(value: string, field: string) {
  if (/\p{Surrogate}/u.test(value)) throw new Error(`Expected well-formed Unicode in ${field}`);
}

export function checkName(name: string) {
  if (typeof name !== 'string' || !name.trim()) throw new Error('A nonempty name is required');
  checkUnicode(name, 'name');
}

export function planSteps<T extends Step>(steps: Iterable<T>): T[] {
  const byName = new Map<string, T>();
  for (const step of steps) {
    checkName(step.name);
    if (byName.has(step.name)) throw new Error(`Duplicate name: ${step.name}`);
    byName.set(step.name, step);
  }
  const ordered: T[] = [];
  const path = new Set<string>();
  const done = new Set<string>();
  const stack: { step: T; next: number }[] = [];
  function enter(name: string) {
    const step = byName.get(name);
    if (!step) throw new Error(`Unknown dependency: ${name}`);
    if (path.has(name)) throw new Error(`Dependency cycle: ${[...path, name].join(' -> ')}`);
    path.add(name);
    stack.push({ step, next: 0 });
  }
  for (const name of byName.keys()) {
    if (done.has(name)) continue;
    enter(name);
    while (stack.length) {
      const frame = stack.at(-1)!;
      const { step } = frame;
      if (frame.next < step.dependencies.length) {
        const dependency = step.dependencies[frame.next++]!;
        if (!done.has(dependency)) enter(dependency);
      } else {
        stack.pop();
        path.delete(step.name);
        done.add(step.name);
        ordered.push(step);
      }
    }
  }
  return ordered;
}
