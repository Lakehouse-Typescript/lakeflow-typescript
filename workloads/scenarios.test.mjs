import assert from 'node:assert/strict';
import { copyFile, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import { catalog } from './catalog.mjs';
import { linkPackages } from './runner.mjs';

// Change an observed result after a genuine end-to-end run. Each change must
// fail its own verifier, even when the output row count is still correct.
const corrupt = {
  revenue: (result) => {
    result.report[0].net++;
  },
  replay: (result) => {
    result.online[0].net++;
  },
  mirror: (result) => {
    result.prior[0].note = 'rewritten';
  },
  retry: (result) => {
    result.copied[1] = 0;
  },
  forecast: (result) => {
    result.predictions[0] = NaN;
  },
  vision: (result) => {
    result.image.data[3] ^= 1;
  },
};

for (const [name, entry] of Object.entries(catalog)) {
  test(`${name} detects corruption`, { timeout: 120000 }, async (t) => {
    const dir = await mkdtemp(join(tmpdir(), 'pipeline-fault-'));
    t.after(() => rm(dir, { recursive: true, force: true }));
    await linkPackages(dir, entry.packages);
    const file = join(dir, name + '.mjs');
    await copyFile(join(import.meta.dirname, name + '.mjs'), file);
    const { prepare } = await import(pathToFileURL(file));
    const workload = prepare(257);
    const output = await workload.run({ dir, stage: async (_, fn) => fn() });
    workload.verify(output);
    corrupt[name](output);
    assert.throws(() => workload.verify(output), { code: 'ERR_ASSERTION' });
  });
}
