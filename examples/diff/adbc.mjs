// Run this example with adbc-typescript and arrow-typescript installed.
import assert from 'node:assert/strict';
import { openDatabase } from 'adbc-typescript';
import { sqlite } from 'adbc-typescript/sqlite';
import { diffSorted, rowsFromBatches } from 'lakeflow/diff';

const db = await openDatabase(sqlite({ batchSize: 1 }));
try {
  const connection = await db.connect();
  await connection.execute('CREATE TABLE readings (id INTEGER, note TEXT)');
  await connection.execute(
    "INSERT INTO readings VALUES (9007199254740993, 'cold'), (9007199254740992, NULL)",
  );
  const reader = await connection.queryStream('SELECT id, note FROM readings ORDER BY id');
  const expected = [
    { id: '9007199254740992', note: null },
    { id: '9007199254740993', note: 'cold' },
  ];
  const report = await diffSorted(rowsFromBatches(reader), expected, {
    keys: ['id'],
    schema: { id: 'integer' },
  });
  assert(report.equal);
  assert(reader.closed);
  console.log('Verified', report.matched, 'rows across one-row ADBC batches.');
} finally {
  await db.close();
}
