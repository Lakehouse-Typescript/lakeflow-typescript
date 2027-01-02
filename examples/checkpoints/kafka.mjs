// This example uses the optional kafka-platform/testing package export.
import assert from 'node:assert/strict';
import { createKafkaTestBroker } from 'kafka-platform/testing';
import { fingerprint, openWriter, MemoryStore, kafkaRanges, kafkaOffsets } from 'lakeflow/checkpoints';

const broker = await createKafkaTestBroker({ brokerOptions: { offsetsTopicPartitions: 1 } });
const topic = 'readings';
const parts = [0, 1].map((partition) => ({ topic, partition }));
const client = broker.client();
const store = new MemoryStore();
const options = { pipeline: 'sensor-rollup', source: 'warehouse/readings/v1', sinks: ['storage', 'index'] };

async function open() {
  const consumer = client.consumer({
    groupId: 'readings-worker',
    autoOffsetReset: 'earliest',
    enableAutoCommit: false,
    fetchMaxWaitMs: 50,
  });
  await consumer.assign(parts);
  return consumer;
}

async function poll(consumer) {
  const records = [];
  const signal = AbortSignal.timeout(10_000);
  while (records.length < 10) {
    records.push(...(await consumer.poll({ signal })));
  }
  assert.equal(records.length, 10);
  const serial = records.map((record) => [
    record.partition,
    String(record.offset),
    Buffer.from(record.value).toString('base64'),
  ]);
  serial.sort(([a], [b]) => a - b);
  return { id: 'first', digest: fingerprint(JSON.stringify(serial)), ranges: kafkaRanges(records) };
}

let consumer;
try {
  const created = await client.createTopics({
    topics: [{ name: topic, numPartitions: 2, replicationFactor: 1 }],
  });
  assert.equal(created.topics[0].errorCode, 0);
  await client.send({
    topic,
    messages: Array.from({ length: 10 }, (_, i) => ({ partition: i % 2, value: String(i) })),
  });
  consumer = await open();
  const batch = await poll(consumer);
  let writer = await openWriter(store, options);
  await assert.rejects(
    writer.run(batch, ({ sink }) => {
      if (sink === 'index') {
        throw new Error('index unavailable');
      }
      return 'storage/v1';
    }),
    /index unavailable/,
  );
  assert.deepEqual(
    (await consumer.committed(parts)).map((x) => x.offset),
    [null, null],
  );
  await consumer.close();
  consumer = await open();
  writer = await openWriter(store, options);
  const committed = await writer.run(await poll(consumer), ({ sink }) => {
    assert.equal(sink, 'index');
    return 'index/v1';
  });
  await consumer.commit(kafkaOffsets(topic, committed.offsets, 'bigint'));
  assert.deepEqual(
    (await consumer.committed(parts)).map((x) => x.offset),
    [5n, 5n],
  );
  console.log('Recovered ten events across two partitions. Both committed offsets are 5.');
} finally {
  try {
    await consumer?.close();
  } finally {
    await broker.close();
  }
}
