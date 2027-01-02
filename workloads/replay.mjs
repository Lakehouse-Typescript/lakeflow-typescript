import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Pipeline } from 'beam-typescript';
import { FeatureStore, writeAtomic } from 'chronon-typescript';
import { decodeKafka, ingestRows } from 'chronon-typescript/integrations';
import { createKafkaTestBroker } from 'kafka-platform/testing';

const topic = 'payments';
const partition = { topic, partition: 0 };
const hour = 3_600_000;
const start = Date.UTC(2026, 0, 1);
const project = {
  groupBys: [
    {
      name: 'ledger',
      keys: ['customer'],
      sources: [{ table: topic, eventId: ['id'] }],
      accuracy: 'temporal',
      windowMode: 'sliding',
      aggregations: [
        { operation: 'sum', inputColumn: 'cents', windows: ['1h'] },
        { operation: 'count', windows: ['1h'] },
      ],
    },
  ],
  joins: [
    {
      name: 'risk',
      joinParts: [{ groupBy: 'ledger' }],
      derivations: [
        { name: 'net', expression: 'coalesce(ledger_cents_sum_1h, 0)' },
        { name: 'count', expression: 'coalesce(ledger_count_1h, 0)' },
      ],
    },
  ],
};

async function withReader(client, maxPollRecords, read) {
  const reader = client.consumer({
    groupId: 'risk',
    autoOffsetReset: 'earliest',
    enableAutoCommit: false,
    maxPollRecords,
  });
  try {
    await reader.assign([partition]);
    return await read(reader);
  } finally {
    await reader.close();
  }
}

async function processBatch(reader, store, offsets) {
  const signal = AbortSignal.timeout(10_000);
  let records;
  do {
    signal.throwIfAborted();
    records = await reader.poll({ signal });
  } while (records.length === 0);
  for (const record of records) {
    offsets.push(record.offset);
  }
  const payments = new Pipeline()
    .create(records)
    .map(decodeKafka)
    .filter((row) => row.kind !== 'declined')
    .map(({ id, ts, customer, kind, cents }) => ({
      id,
      ts,
      customer,
      cents: kind === 'refund' ? -cents : cents,
    }));
  return ingestRows(store, topic, payments, { batchSize: 512 });
}

export function prepare(size) {
  const customers = Array.from({ length: 11 }, (_, i) => 'user-' + i);
  const times = [0, 2 * hour, hour - 1, hour, 1, hour + 1, 2 * hour - 1];
  const input = Array.from({ length: size }, (_, i) => ({
    id: String(9007199254740993n + BigInt(i)),
    customer: customers[i % customers.length],
    ts: start + times[i % times.length],
    cents: ((37 * i) % 10_000) + 1,
    kind: i % 13 === 12 ? 'declined' : i % 5 === 0 ? 'refund' : 'payment',
  }));
  const queries = customers.flatMap((customer) =>
    [hour, hour + 1, 2 * hour, 2 * hour + 1].map((delta) => ({ customer, ts: start + delta })),
  );
  const expected = queries.map(({ customer, ts }) => {
    let net = 0,
      count = 0;
    for (const row of input) {
      if (row.customer !== customer || row.ts < ts - hour || row.ts >= ts) {
        continue;
      }
      if (row.kind === 'payment') {
        net += row.cents;
      } else if (row.kind === 'refund') {
        net -= row.cents;
      } else {
        continue;
      }
      count++;
    }
    return { customer, ts, net, count };
  });
  const maxPoll = Math.min(2048, Math.ceil(size / 3));
  return {
    async run({ stage, dir }) {
      const path = join(dir, 'risk-checkpoint.json');
      const broker = await stage('start broker', () => createKafkaTestBroker());
      try {
        const client = broker.client();
        try {
          await stage('publish', async () => {
            for (let i = 0; i < size; i += 2048) {
              const messages = input.slice(i, i + 2048).map((row) => ({
                partition: 0,
                key: row.id,
                value: JSON.stringify(row),
              }));
              await client.send({ topic, messages });
            }
          });
          const before = [],
            after = [];
          const saved = await stage('consume and checkpoint', () =>
            withReader(client, maxPoll, async (reader) => {
              const store = new FeatureStore(project);
              const first = await processBatch(reader, store, before);
              await writeAtomic(path, store.checkpoint());
              await reader.commit();
              const committed = before.length;
              const pending = await processBatch(reader, store, before);
              // Close after saving the next batch and before acknowledging it to Kafka.
              await writeAtomic(path, store.checkpoint(), { replace: true });
              return { committed, first, pending, version: store.version };
            }),
          );
          const recovered = await stage('restore and replay', () =>
            withReader(client, maxPoll, async (reader) => {
              const store = FeatureStore.restore(await readFile(path, 'utf8'), saved.version);
              let accepted = 0,
                duplicates = 0;
              while (saved.committed + after.length < size) {
                const batch = await processBatch(reader, store, after);
                accepted += batch.accepted;
                duplicates += batch.duplicates;
              }
              await writeAtomic(path, store.checkpoint(), { replace: true });
              await reader.commit();
              const [last] = await reader.committed([partition]);
              return { store, accepted, duplicates, offset: last.offset };
            }),
          );
          const { store, ...counts } = recovered;
          const online = await stage('online features', () =>
            queries.map(({ customer, ts }) => ({
              customer,
              ts,
              ...store.fetchJoin('risk', { customer }, ts),
            })),
          );
          const training = await stage('training features', () => store.trainingSet('risk', queries).rows);
          return { before, after, saved, counts, online, training };
        } finally {
          await client.disconnectAsync();
        }
      } finally {
        await broker.close();
      }
    },
    verify({ before, after, saved, counts, online, training }) {
      assert.ok(saved.committed > 0 && before.length > saved.committed && before.length < size);
      assert.equal(after.length, size - saved.committed);
      for (const [i, offset] of before.entries()) {
        assert.equal(offset, BigInt(i));
      }
      for (const [i, offset] of after.entries()) {
        assert.equal(offset, BigInt(saved.committed + i));
      }
      assert.equal(counts.offset, BigInt(size));
      const valid = (from, to) => input.slice(from, to).filter((row) => row.kind !== 'declined').length;
      assert.deepEqual(saved.first, { accepted: valid(0, saved.committed), duplicates: 0 });
      assert.deepEqual(saved.pending, { accepted: valid(saved.committed, before.length), duplicates: 0 });
      assert.equal(counts.accepted, valid(before.length, size));
      assert.equal(counts.duplicates, saved.pending.accepted);
      assert.ok(counts.duplicates > 0);
      assert.deepEqual(online, expected);
      assert.deepEqual(training, expected);
      return {
        committedOffset: Number(counts.offset),
        accepted: valid(0, size),
        replayed: before.length - saved.committed,
        duplicates: counts.duplicates,
        pointInTimeChecks: expected.length,
      };
    },
  };
}
