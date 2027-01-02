// Compile-only examples of the public interfaces used at each pipeline boundary.
import { DAG, LocalExecutor, task } from 'airflow-typescript';
import { field, schema, tableFromRows, tableToIPC } from 'arrow-typescript';
import { readAvro, writeAvro } from 'avro-type';
import { Pipeline as Beam } from 'beam-typescript';
import { FeatureStore } from 'chronon-typescript';
import { decodeKafka, ingestRows } from 'chronon-typescript/integrations';
import { createTable, s } from 'delta-typescript';
import type { DuckDB } from 'duckdb-typescript';
import { decode, toImageData } from 'ffmpeg-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import { Image as Magick } from 'imagemagick-typescript';
import type { KafkaTestBroker } from 'kafka-platform/testing';
import { np } from 'numpy-typescript';
import cv from 'opencv-typescript';
import { fromQueryResult, readCSV } from 'pandas-typescript';
import { readParquet, writeParquet } from 'parquet-typescript';
import type { Server } from 'postgres-database';
import { PostgresProtocolClient } from 'postgres-protocol';
import { asMatrix, stats } from 'scipy-typescript';
import { Image as Skia } from 'skia-typescript';
import { LinearRegression, Pipeline, StandardScaler, loadPredictor, saveModel } from 'sklearn-typescript';
import type { SparkSession } from 'spark-typescript/sql';
import { syncDeltaToIceberg } from 'xtable-typescript';

export async function revenue(db: DuckDB) {
  const bytes = writeParquet([{ name: 'qty', type: 'int' }], [{ qty: 2 }, { qty: null }]);
  const rows = await readParquet(bytes, { filter: { column: 'qty', op: 'not-null' } });
  const sales = tableFromRows(rows, schema([field('qty', 'int32', false)]));
  await db.registerArrow('sales', tableToIPC(sales));
  const result = await db.query('SELECT qty FROM sales');
  return fromQueryResult(result).sortValues('qty').toRecords();
}

export async function mirror(path: string, spark: SparkSession) {
  const table = await createTable(path, s.struct({ id: s.long(), note: s.string().nullable() }), {
    rows: [{ id: 9007199254740993n, note: null }],
  });
  const initial = await syncDeltaToIceberg(path);
  await table.update({ where: 'id > 0', values: { note: 'reconciled' } });
  const mirror = await LocalTable.open(`${path}/_iceberg`);
  const prior = mirror.scan({ snapshotId: initial.snapshotId });
  return { prior, current: await spark.read.delta(path).select('id', 'note').collect() };
}

export async function replay(broker: KafkaTestBroker, store: FeatureStore) {
  const client = broker.client();
  const reader = client.consumer({ groupId: 'risk', enableAutoCommit: false });
  try {
    await reader.assign([{ topic: 'payments', partition: 0 }]);
    const payments = new Beam()
      .create(await reader.poll())
      .map(decodeKafka)
      .filter((row) => row.kind !== 'declined');
    const result = await ingestRows(store, 'payments', payments, { batchSize: 512 });
    const restored = FeatureStore.restore(store.checkpoint(), store.version);
    return { duplicates: result.duplicates, features: restored.fetchJoin('risk', { customer: 'a' }, 1) };
  } finally {
    await reader.close();
    await client.disconnectAsync();
  }
}

export async function retry(server: Server, password: string) {
  const bytes = writeAvro(
    {
      type: 'record',
      name: 'Payment',
      fields: [
        { name: 'id', type: 'long' },
        { name: 'cents', type: 'int' },
      ],
    },
    [{ id: 9007199254740993n, cents: 42 }],
  );
  function* chunks() {
    for (const row of readAvro(bytes).records) {
      if (
        !row ||
        typeof row !== 'object' ||
        !('id' in row) ||
        typeof row.id !== 'bigint' ||
        !('cents' in row) ||
        typeof row.cents !== 'number'
      ) {
        throw new TypeError('Invalid payment');
      }
      yield Buffer.from(`${row.id}\t${row.cents}\n`);
    }
  }
  const load = task(
    'load',
    async () => {
      const client = await PostgresProtocolClient.connect({
        host: '127.0.0.1',
        port: server.port,
        user: 'postgres',
        database: 'postgres',
        password,
      });
      try {
        return await client.copyFrom('COPY batch FROM STDIN', chunks());
      } finally {
        await client.close();
      }
    },
    { retries: 1, retryDelayMs: 0 },
  );
  return new LocalExecutor().run(new DAG({ dagId: 'settlement', tasks: [load] }));
}

function numeric(value: unknown) {
  if (typeof value !== 'number') {
    throw new TypeError('Expected numeric value');
  }
  return value;
}

export function forecast(csv: string, future: number[][]) {
  const frame = readCSV(csv);
  const matrix = frame.toMatrix(['temperature', 'wind', 'load']);
  const features = asMatrix(np.array(matrix).slice('::-1', ':'));
  const labels = frame.get('net_kw').values.toReversed().map(numeric);
  const model = new Pipeline([new StandardScaler()], new LinearRegression()).fit(features, labels);
  const predictions = loadPredictor(saveModel(model)).predict(future);
  return stats.describe(predictions.map(numeric)).mean;
}

export function vision(width: number, height: number, data: Uint8ClampedArray) {
  const png = Skia.fromImageData({ width, height, data }).encodeToBytes();
  const { video } = decode(png);
  if (!video) {
    throw new TypeError('Expected a video frame');
  }
  const matrix = cv.rotate(cv.fromImageData(toImageData(video)), cv.ROTATE_90_CLOCKWISE);
  return Magick.fromImageData(cv.toImageData(matrix)).encode('png');
}
