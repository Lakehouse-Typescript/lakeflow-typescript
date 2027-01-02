import { RestCatalog } from 'iceberg-typescript/rest';
import { planMaintenance } from 'lakeflow/pilot';

const { ICEBERG_CATALOG_URL: url, ICEBERG_BEARER_TOKEN: token } = process.env;
if (!url) {
  throw new Error('Set ICEBERG_CATALOG_URL to the trusted catalog endpoint');
}
const catalog = await RestCatalog.connect(url, {
  ...(token && { token }),
  allowLocalFileIO: process.argv.includes('--allow-local-files'),
});
const target = { format: 'iceberg', identifier: { namespace: ['retail'], name: 'orders' } };
const plan = await planMaintenance(target, { catalog, minFiles: 3 });
console.log(JSON.stringify(plan, null, 2));
