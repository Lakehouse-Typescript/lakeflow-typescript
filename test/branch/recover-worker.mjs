import { FileStorage } from 'delta-typescript';
import { Lakebranch } from 'lakeflow/branch';

const [workspace] = process.argv.slice(2);
const create = FileStorage.prototype.create;
FileStorage.prototype.create = async function (key, bytes) {
  const saved = await create.call(this, key, bytes);
  if (saved && /^_delta_log\/\d{20}\.json$/.test(key)) {
    process.exit(81);
  }
  return saved;
};
await new Lakebranch(workspace).open('deploy').merge({ allowPartial: true });
throw new Error('Expected a log publication');
