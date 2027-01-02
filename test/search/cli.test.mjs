import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { fuse } from 'lakeflow/search';

const cli = fileURLToPath(new URL('../../dist/cli.js', import.meta.url));
const sample = fileURLToPath(new URL('../../examples/search/rankings.json', import.meta.url));
const input = readFileSync(sample, 'utf8');
const rankings = JSON.parse(input);

function run(args, text = '') {
  const result = spawnSync(process.execPath, [cli, 'search', ...args], {
    input: text,
    encoding: 'utf8',
    timeout: 5000,
  });
  if (result.error) {
    throw result.error;
  }
  return result;
}

function query(args, text) {
  const { status, stderr, stdout } = run(['query', ...args], text);
  assert.equal(status, 0, stderr);
  assert.equal(stderr, '');
  return JSON.parse(stdout);
}

test('help describes the input shape and includes a working pipeline', () => {
  for (const args of [['--help'], ['query', '-h']]) {
    const { status, stdout } = run(args);
    assert.equal(status, 0);
    assert.match(stdout, /lakeflow search query/);
    assert.match(stdout, /--min-sources/);
    const example = stdout.match(/echo '(.+)' \| lakeflow search query -/)[1];
    assert.equal(query(['-'], example).hits[0].id, '9007199254740993');
  }
});

test('file queries preserve string IDs, contributions and page offsets', () => {
  const page = query([sample, '--limit', '1', '--explain', '--snapshot', 'deliveries-v7']);
  assert.deepEqual(page, fuse(rankings, { limit: 1, explain: true }));
  assert.equal(page.hits[0].id, '9007199254740993');
  assert.equal(page.hits[0].matches, 2);
  const next = query(['--offset', String(page.nextOffset), sample]);
  assert.deepEqual(
    next.hits.map((hit) => hit.id),
    ['9007199254740995', '9007199254740994'],
  );
  assert.equal(next.nextOffset, null);
});

test('stdin agrees with the public engine across all methods and score filters', () => {
  for (const method of ['rrf', 'qdrant-rrf', 'relative', 'dbsf']) {
    const actual = query(['--method', method, '--min-sources', '2', '--min-score=-0.5'], input);
    assert.deepEqual(actual, fuse(rankings, { method, minSources: 2, minScore: -0.5 }));
  }
  assert.deepEqual(query(['-', '--k', '0', '--limit', '0'], input), fuse(rankings, { k: 0, limit: 0 }));
  const exact = '[{"name":"id","snapshot":"v1","hits":[{"id":"001","score":1},{"id":"1","score":0}]}]';
  assert.deepEqual(
    query([], exact).hits.map((hit) => hit.id),
    ['001', '1'],
  );
});

test('invalid input and options produce actionable errors with empty stdout', () => {
  for (const [args, text, expected] of [
    [['rank'], '', /query command/],
    [['query', sample, sample], '', /one JSON file/],
    [['query', '--missing'], '', /Unknown option/],
    [['query', '--limit', '1.5'], input, /--limit/],
    [['query', '--method', 'random'], input, /fusion method/],
    [['query', '--snapshot', 'old'], input, /Snapshot mismatch/],
    [['query'], '{', /Invalid JSON in stdin/],
    [['query'], '{}', /array of rankings/],
    [['query'], '[null]', /hits array/],
    [['query'], input.replace('"9007199254740993"', '9007199254740993'), /Quote each ID/],
    [['query'], input.replace('deliveries-v7', 'v6'), /Snapshot mismatch/],
    [['query'], input.replace('"score": 12', '"score": 1e999'), /finite/],
  ]) {
    const result = run(args, text);
    assert.equal(result.status, 1, result.stdout);
    assert.equal(result.stdout, '');
    assert.match(result.stderr, expected);
    assert.match(result.stderr, /query --help/);
    assert.doesNotMatch(result.stderr, /\n +at /);
  }
});
