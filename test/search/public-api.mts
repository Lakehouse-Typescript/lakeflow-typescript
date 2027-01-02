import {
  fuse,
  prepareFusion,
  prepareSearch,
  search,
  type PreparedResults,
  type Page,
  type Ranking,
} from 'lakeflow/search';
const text: Ranking<bigint> = { name: 'text', snapshot: 'A', hits: [{ id: 9223372036854775807n, score: 1 }] };
const output: Page<bigint> = fuse([text], { filter: (id) => id > 0n });
const remote = await search<bigint>([{ name: text.name, search: () => text }], { snapshot: 'A' });
if (remote.hits[0]?.id !== output.hits[0]?.id) {
  throw new Error('Snapshot ID mismatch');
}

const prepared: PreparedResults<bigint> = prepareFusion([text], { filter: (id) => id > 0n });
const remotePages = await prepareSearch<bigint>([{ name: text.name, search: () => text }], { snapshot: 'A' });
const id: bigint | undefined = remotePages.page({ limit: 1 }).hits[0]?.id;
if (prepared.page().hits[0]?.id !== id || id !== 9223372036854775807n) {
  throw new Error('Prepared search lost an exact ID');
}

const explained = { snapshot: 'A', explain: true } as const;
const sources = [{ name: text.name, search: () => text }];
const pages = [
  fuse([text], explained),
  prepareFusion([text], explained).page(),
  await search(sources, explained),
  (await prepareSearch(sources, explained)).page(),
];
for (const page of pages) {
  const source: string | undefined = page.hits[0]?.contributions[0]?.source;
  if (source !== 'text') {
    throw new Error('Missing score breakdown');
  }
}
