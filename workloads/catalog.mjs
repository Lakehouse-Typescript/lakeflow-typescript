import { resolve } from 'node:path';

const repositories = {
  'avro-type': 'avro-typescript',
  'delta-typescript': 'delta typescript',
  'spark-typescript': 'spark',
};

export function repoFor(name) {
  if (process.env.PIPELINE_BUILDS) {
    return resolve(process.env.PIPELINE_BUILDS, name);
  }
  return resolve(
    process.env.LAKEFLOW_WORKSPACE ?? resolve(import.meta.dirname, '../..'),
    repositories[name] ?? name,
  );
}

export const catalog = {
  revenue: {
    unit: 'orders',
    packages: ['parquet-typescript', 'arrow-typescript', 'duckdb-typescript', 'pandas-typescript'],
    check:
      'Join prices after filtering missing quantities. Check every accepted order and each depot’s count, net cents and largest 64-bit ID.',
    api: 'DuckDB accepts Arrow IPC and pandas accepts the query result directly. To pin the physical types, this pipeline declares separate Parquet and Arrow schemas. Arrow also supports inference.',
  },
  replay: {
    unit: 'events',
    packages: ['kafka-platform', 'beam-typescript', 'chronon-typescript'],
    check:
      'Reopen a consumer after saving state and before committing offsets. Check every offset, deduplication and 44 time windows in both online and training results.',
    api: 'Chronon consumes Beam output directly. The Kafka decoder plugs into Beam. For this transformation the application supplies stable event IDs and orders checkpoint writes before offset commits.',
  },
  mirror: {
    unit: 'orders',
    packages: ['delta-typescript', 'xtable-typescript', 'iceberg-typescript', 'spark-typescript'],
    check:
      'Correct web orders, remove refunds, resync twice and compare the current and historical Iceberg rows plus a Spark projection.',
    api: 'XTable needs only the Delta path and returns a reusable snapshot ID. Spark projections return positional arrays while Iceberg scans yield named rows.',
  },
  retry: {
    unit: 'payments',
    packages: ['avro-type', 'airflow-typescript', 'postgres-database', 'postgres-protocol'],
    check:
      'Inject an Airflow task failure after a SQL commit. Reconnect, load the same Avro batch again and check both COPY counts, both insert counts and every settlement.',
    api: 'Airflow owns the retry. The application streams COPY text chunks, enforces idempotency in SQL and handles positional text results. Strict consumers narrow the Avro records.',
  },
  forecast: {
    unit: 'training rows',
    packages: ['pandas-typescript', 'numpy-typescript', 'scipy-typescript', 'sklearn-typescript'],
    check:
      'Reverse time order, fit scaled regression, persist and reload it. Check all features, labels, held-out forecasts and the mean against a known formula.',
    api: 'The fitted scaler and model share a JSON round trip. Strict callers validate numeric labels and restored predictions. Converting the strided NumPy view to a matrix materializes rows and the labels need the same reversal.',
  },
  vision: {
    unit: 'pixels',
    packages: ['skia-typescript', 'ffmpeg-typescript', 'opencv-typescript', 'imagemagick-typescript'],
    check:
      'Rotate a synthetic camera frame, locate bright regions and reopen the archived PNG. Check every bounding box and every RGBA byte.',
    api: 'All four packages exchange ImageData. The strict consumer checks for a video stream. The pipeline specifies the OpenCV BGRA conversion.',
  },
};
