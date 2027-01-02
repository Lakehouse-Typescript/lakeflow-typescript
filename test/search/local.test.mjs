import test from 'node:test';
import assert from 'node:assert/strict';
import { buildHybridIndex } from 'lakeflow/search/local';
const settings = { snapshot: 'freeze' };
const row = { id: 1n, text: 'tea', vector: [1, 2] };

test('documents validate before any optional search engine loads', async () => {
  await assert.rejects(buildHybridIndex([], settings), /dimensions/);
  await assert.rejects(buildHybridIndex([row, { ...row, id: 1 }], settings), /Duplicate/);
  await assert.rejects(buildHybridIndex([{ ...row, id: 9007199254740992 }], settings), /bigint/);
  await assert.rejects(buildHybridIndex([{ ...row, vector: [Infinity] }], settings), /finite/);
  await assert.rejects(buildHybridIndex([{ ...row, vector: [1e100] }], settings), /Float32/);
  await assert.rejects(buildHybridIndex([{ ...row, vector: [0, 0] }], settings), /nonzero/);
  await assert.rejects(buildHybridIndex([row, { ...row, id: 2n, vector: [1] }], settings), /dimensions/);
  await assert.rejects(buildHybridIndex([row], { snapshot: '' }), /snapshot/);
});

test('a failed vector build closes its writer before propagating the error', async () => {
  let closed = false;
  class IndexWriter {
    addDocument() {}
    close() {
      closed = true;
    }
  }
  class IndexFlatCosine {
    add() {
      throw new Error('vector build stopped');
    }
  }
  await assert.rejects(
    buildHybridIndex([row], { snapshot: 'v', engines: { IndexWriter, IndexFlatCosine } }),
    /vector build stopped/,
  );
  assert.equal(closed, true);
});
