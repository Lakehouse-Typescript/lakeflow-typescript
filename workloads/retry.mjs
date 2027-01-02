import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { DAG, LocalExecutor, task } from 'airflow-typescript';
import { readAvro, writeAvro } from 'avro-type';
import { Server } from 'postgres-database';
import { PostgresProtocolClient } from 'postgres-protocol';

const schema = {
  type: 'record',
  name: 'Payment',
  fields: [
    { name: 'id', type: 'long' },
    { name: 'cents', type: 'int' },
  ],
};

function* copyChunks(bytes) {
  let chunk = '';
  for (const row of readAvro(bytes).records) {
    chunk += `${row.id}\t${row.cents}\n`;
    if (chunk.length >= 65536) {
      yield Buffer.from(chunk);
      chunk = '';
    }
  }
  if (chunk) {
    yield Buffer.from(chunk);
  }
}

export function prepare(size) {
  const payments = Array.from({ length: size }, (_, i) => ({
    id: 9007199254740993n + BigInt(i),
    cents: ((i * 7919) % 10001) - 4000,
  }));
  const expected = payments.map(({ id, cents }) => [String(id), String(cents)]);
  return {
    async run({ stage, dir }) {
      const host = '127.0.0.1';
      const password = randomUUID();
      const server = await stage('start database', () =>
        Server.start({
          dataDir: join(dir, 'db'),
          host,
          port: 0,
          init: { password },
        }),
      );
      const connect = () =>
        PostgresProtocolClient.connect({
          host,
          port: server.port,
          user: 'postgres',
          database: 'postgres',
          password,
        });
      let attempts = 0;
      let rows, auditedAttempt;
      const copied = [],
        inserted = [];
      try {
        const bytes = await stage('encode Avro', () => writeAvro(schema, payments));
        const loadBatch = async () => {
          const client = await connect();
          try {
            await client.query('BEGIN');
            await client.query(
              'CREATE TABLE IF NOT EXISTS payments (id bigint PRIMARY KEY, cents int NOT NULL)',
            );
            await client.query('CREATE TEMP TABLE batch (id bigint, cents int) ON COMMIT DROP');
            const copy = await client.copyFrom('COPY batch FROM STDIN', copyChunks(bytes));
            copied.push(Number(copy.rowCount));
            const [result] = await client.query(
              'INSERT INTO payments SELECT * FROM batch ON CONFLICT (id) DO NOTHING',
            );
            await client.query('COMMIT');
            inserted.push(Number(result.rowCount));
          } finally {
            await client.close();
          }
        };
        const load = task(
          'load',
          async () => {
            attempts++;
            await stage(attempts === 1 ? 'initial load' : 'replayed load', loadBatch);
            // Simulate losing the task acknowledgement after the database commit.
            if (attempts === 1) {
              throw new Error('Injected post-commit failure');
            }
            return attempts;
          },
          { retries: 1, retryDelayMs: 0, retryExponentialBackoff: 0 },
        );
        const audit = task('audit', ({ xcom }) =>
          stage('audit settlements', async () => {
            const client = await connect();
            try {
              const [result] = await client.query('SELECT id, cents FROM payments ORDER BY id');
              rows = result.rows;
              auditedAttempt = xcom.pull('load');
              return rows.length;
            } finally {
              await client.close();
            }
          }),
        ).dependsOn(load);
        const dag = new DAG({ dagId: 'settlement', tasks: [load, audit] });
        const result = await new LocalExecutor().run(dag);
        return { state: result.dagRun.state, attempts, auditedAttempt, copied, inserted, rows };
      } finally {
        await stage('stop database', () => server.stop());
      }
    },
    verify({ state, attempts, auditedAttempt, copied, inserted, rows }) {
      assert.equal(state, 'success');
      assert.equal(attempts, 2);
      assert.equal(auditedAttempt, 2);
      assert.deepEqual(copied, [size, size]);
      assert.deepEqual(inserted, [size, 0]);
      assert.deepEqual(rows, expected);
      return { attempts, copied, inserted, settled: rows.length };
    },
  };
}
