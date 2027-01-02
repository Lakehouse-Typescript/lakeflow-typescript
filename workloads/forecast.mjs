import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { np } from 'numpy-typescript';
import { readCSV } from 'pandas-typescript';
import { asMatrix, stats } from 'scipy-typescript';
import { LinearRegression, Pipeline, StandardScaler, loadPredictor, saveModel } from 'sklearn-typescript';

const tolerance = 1e-8;
const netPower = ([temperature, wind, load]) => 17 + 2 * temperature - 3 * wind + load / 4;
const trainingRow = (i) => [i % 31, (13 * i) % 47, Math.floor(i / 3) % 23];

export function prepare(size) {
  const rows = Array.from({ length: size }, (_, i) => {
    const [temperature, wind, load] = trainingRow(i);
    return [wind, load, temperature, netPower([temperature, wind, load])].join(',');
  });
  const csv = 'wind,load,temperature,net_kw\n' + rows.join('\n');
  // Half-degree readings keep every forecast outside the training set.
  const future = Array.from({ length: size }, (_, i) => [(i % 17) + 0.5, (i * 5) % 37, (i * 3) % 29]);
  const expected = future.map(netPower);
  const mean = expected.reduce((sum, value) => sum + value, 0) / size;

  return {
    async run({ stage, dir }) {
      const frame = await stage('read CSV', () => readCSV(csv));
      const { features, labels } = await stage('prepare newest-first features', () => {
        const matrix = frame.toMatrix(['temperature', 'wind', 'load']);
        return {
          features: asMatrix(np.array(matrix).slice('::-1', ':')),
          labels: frame.get('net_kw').values.toReversed(),
        };
      });
      const model = await stage('fit scaled regression', () =>
        new Pipeline([new StandardScaler()], new LinearRegression()).fit(features, labels),
      );
      const restored = await stage('save and reload JSON', async () => {
        const path = join(dir, 'forecast.json');
        await writeFile(path, saveModel(model));
        return loadPredictor(await readFile(path, 'utf8'));
      });
      const predictions = await stage('predict', () => restored.predict(future));
      const summary = await stage('summarize forecasts', () => stats.describe(predictions));
      return { features, labels, predictions, summary };
    },

    verify({ features, labels, predictions, summary }) {
      assert.equal(features.length, size);
      assert.equal(labels.length, size);
      assert.equal(predictions.length, size);
      assert.equal(summary.nobs, size);
      let maxAbsError = 0;
      for (let i = 0; i < size; i++) {
        const row = trainingRow(size - 1 - i);
        assert.deepEqual(features[i], row, `features at row ${i}`);
        assert.equal(labels[i], netPower(row), `label at row ${i}`);
        assert.ok(Number.isFinite(predictions[i]), `forecast ${i} must be a finite number`);
        const error = Math.abs(predictions[i] - expected[i]);
        assert.ok(error <= tolerance, `forecast ${i} expected ${expected[i]}, got ${predictions[i]}`);
        maxAbsError = Math.max(maxAbsError, error);
      }
      assert.ok(
        Number.isFinite(summary.mean) && Math.abs(summary.mean - mean) <= tolerance,
        `mean expected ${mean}, got ${summary.mean}`,
      );
      return { trainingRows: size, forecasts: size, meanKw: summary.mean, maxAbsError, tolerance };
    },
  };
}
