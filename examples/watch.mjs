import { fileArrivals, runJob } from 'lakeflow-typescript';
import pipeline from './files.mjs';

const controller = new AbortController();
process.once('SIGINT', () => controller.abort());
for await (const files of fileArrivals('inbox', { signal: controller.signal })) {
  const job = await runJob([{ name: 'refresh', retries: 2, retryDelayMs: 500, run: () => pipeline.run() }]);
  const refresh = job.tasks.get('refresh');
  if (job.status === 'failed') throw refresh.error;
  console.log(files, refresh.output.metrics, pipeline.read('gold'));
}
