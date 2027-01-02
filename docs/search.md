# Combining ranked results

[LakeFlow modules](../README.md#modules) · [CLI](../README.md#command-line) · [Examples](../examples/search)

[Fuse a JSON file or pipeline](#fuse-a-json-file-or-pipeline) · [Choose a method](#choose-a-method) · [Keep IDs and snapshots exact](#keep-ids-and-snapshots-exact) · [Run parallel retrieval](#run-parallel-retrieval) · [Page through matches](#page-through-matches) · [Build a local index](#build-a-local-index) · [Search a Lance snapshot](#search-a-lance-snapshot) · [Verify and measure](#verify-and-measure) · [Sync from Iceberg or Delta](#sync-from-iceberg-or-delta)

## Fuse a JSON file or pipeline

`lakeflow search query [FILE]` reads one JSON array from a file or standard input. Each source supplies best-first hits from one shared snapshot. Use quoted string IDs so `"001"` and `"1"` identify distinct records.

```json
[
  { "name": "text", "snapshot": "v7", "hits": [{ "id": "9007199254740993", "score": 12 }] },
  { "name": "distance", "snapshot": "v7", "order": "asc", "hits": [{ "id": "9007199254740993", "score": 0.09 }] }
]
```

Save the array as `rankings.json` and run either command with the installed executable.

```sh
lakeflow search query rankings.json --snapshot v7 --method rrf --k 60 --limit 5 --explain
lakeflow search query - --method relative --min-sources 2 --min-score 1 < rankings.json
```

The command writes one JSON page to stdout. Use `--offset` with the previous page's `nextOffset` to continue. A null offset marks the final page. Input and snapshot errors go to stderr with a nonzero exit status. From a checkout, run `npm run build` and use `node dist/cli.js search` in place of `lakeflow search`.

## Choose a method

Each source contains a unique `name`, its `snapshot` token and best-first `hits`. Each hit carries an exact `id` and a finite `score`. The optional `weight` defaults to 1. A zero weight disables that source. Every contribution includes its original rank and score when `explain: true`.

| Method | Contribution per source | Useful when |
| --- | --- | --- |
| `rrf` | Weight divided by the sum of the one-based rank and `k`. The default `k` is 60 | Scores use different scales |
| `qdrant-rrf` | Reciprocal of the sum of rank divided by weight and `k - 1`. The default `k` is 2 | Reproducing Qdrant rank weights |
| `relative` | Weight times the score's position between the source minimum and maximum | The size of the score gap matters |
| `dbsf` | Weight times 0.5 plus the weighted deviation from the mean divided by six sample standard deviations | The candidate distribution is informative |

Rank methods use the supplied order. For relative and distribution scores, set `order: 'asc'` on a distance source so that lower costs are better. A constant list contributes its weight in relative mode, or half its weight in distribution mode. DBSF allows a strong outlier to exceed the ordinary zero-to-one interval. Range scaling before moment estimation keeps very large values finite. Combined scores are checked before publication.

Filter by `minSources` to require several independent matches. Use `minScore` to threshold the final score. A synchronous `filter(id)` controls visibility before rank assignment and normalization. Put tenant restrictions in the underlying retrieval query too, so each source can fill its candidate window with eligible hits.

## Keep IDs and snapshots exact

Use strings, bigint or safe integers. A numeric 42 and 42n share an identity. The string "42" stays separate. Results use the first representation encountered. Duplicate IDs within a source are reported. When tied, scores sort by ascending numeric ID and then by UTF-16 string order. Keep IDs and versions as decimal strings at JSON boundaries when the receiver uses standard JSON number parsing.

The snapshot token must agree in type and value across all sources. An explicit `snapshot` in the options pins the expected version. For a live database, obtain the token from a committed revision, read the corresponding revision, and return the revision that was actually read. A mismatch rejects the query. The caller controls the mapping from a common revision to each backing store.

## Run parallel retrieval

```ts
import { search, type Retriever } from 'lakeflow/search'

const text: Retriever<bigint> = {
  name: 'description',
  search({ snapshot, limit, signal }) {
    signal.throwIfAborted()
    const rows = [{ id: 101n, score: 11 }]
    return { snapshot: 'daily-v4', hits: rows.slice(0, limit) }
  },
}
const vector: Retriever<bigint> = {
  name: 'vector',
  async search({ signal }) {
    signal.throwIfAborted()
    return { snapshot: 'daily-v4', hits: [{ id: 101n, score: 0.94 }] }
  },
}
const page = await search([text, vector], {
  snapshot: 'daily-v4',
  candidates: 100,
  limit: 5,
  signal: AbortSignal.timeout(2000),
})
console.log(page.hits)
```

The retrievers run concurrently. They receive a shared cancellation signal and a per-source limit. A retrieval failure, stale response or caller cancellation ends the query and signals the remaining requests. Each retriever owns its transport cleanup. The result order follows the source list and ranking rules across independent completion schedules.

## Page through matches

Use `prepareSearch` to fetch the rankings once and page through a fixed result. For rankings already in memory, `prepareFusion(rankings, options)` returns the same page reader. Both apply the filter once per distinct ID, sort the eligible hits and retain the final order and explanations.

```ts
import { prepareSearch } from 'lakeflow/search'

const results = await prepareSearch([text, vector], {
  snapshot: 'daily-v4',
  candidates: 100,
  explain: true,
})
for (let offset: number | null = 0; offset !== null;) {
  const page = results.page({ offset, limit: 20 })
  console.log(page.hits)
  offset = page.nextOffset
}
```

`candidates` sets each retriever's depth. Two lists of 100 candidates can contain up to 200 distinct IDs. `total` counts eligible distinct IDs across the union. Use `nextOffset` until it becomes null. A prepared search defaults to 100 candidates per source. Prepare a new result for a new snapshot, query or visibility rule.

For a single page use `fuse`, `search` or a local index's `search`. When calling search separately for each page, choose a fixed candidate depth at least as large as the page size and keep the snapshot, filter and query fixed. A larger candidate window may change the ranking.

A small page uses a bounded heap for the best `offset + limit` matches. The score map still needs space for each distinct candidate. Larger pages use a full comparison sort. Explanations retain one record for each eligible source contribution. A zero limit returns only the count and snapshot.

## Build a local index

Install the two optional peers alongside this package. From a checkout with the three project directories next to each other, run `npm ci` in each directory. Pack each package with `npm pack` and install the three archives together in the consumer project. An application that already imports both constructors can inject them explicitly.

```ts
import { IndexWriter } from 'lucene-typescript'
import { IndexFlatCosine } from 'faiss-typescript'
import { buildHybridIndex } from 'lakeflow/search/local'

const index = await buildHybridIndex([
  { id: 101n, text: 'Berlin shipment', vector: [1, 2] },
  { id: 102n, text: 'Hamburg shipment', vector: [2, 1] },
], {
  snapshot: 12n,
  engines: { IndexWriter, IndexFlatCosine },
})
const result = index.search({ text: 'shipment', vector: [1, 2] }, {
  filter: id => id === 101n,
  lexicalWeight: 2,
  vectorWeight: 1,
  limit: 1,
})
console.log(result.hits[0]?.id)
```

The index copies input documents into a Lucene snapshot and a flat FAISS cosine index using private dense ordinals. Text queries use Lucene syntax. Vectors have a fixed dimension, finite Float32 components and a nonzero norm. The local adapter applies the filter inside FAISS and fetches additional Lucene pages as needed. Query text, a vector, or both. Use `index.get(id)` to read the original text and exact ID. Build a fresh index for a later revision.

## Search a Lance snapshot

Use `buildLanceIndex` with an open `lance-typescript` dataset and a build of
`faiss-typescript` that exposes `IndexFlat64.addArrow`. The [delivery example](../examples/search/lance.mjs)
creates the dataset from Arrow, combines Lance full-text retrieval with FAISS
neighbors, and reads the titles of the final matches.

```ts
import { buildLanceIndex, prepareSearch } from 'lakeflow/search'

const index = await buildLanceIndex(dataset, { id: 'id', vector: 'embedding', metric: 'l2' })
const source = index.retriever([1, 0], { filter: id => permitted.has(id) })
const results = await prepareSearch([source], { snapshot: index.snapshot, candidates: 100 })
const batch = await index.take(results.page({ limit: 10 }), ['id', 'title'])
```

The build scans only the selected ID and vector fields. Give each live document
a distinct signed `int64` ID. The embedding is a floating-point fixed-size list.
FAISS retains the indexed vectors as Float32. The index keeps a map from each
ID to its visible position in the snapshot. A missing embedding still allows
a text match. `index.size` counts all documents, and `index.vectors` counts
the ones with embeddings.

The retriever applies its filter before selecting the nearest candidates.
Squared L2 distances rank low to high. Inner product (`ip`) and cosine similarities
rank high to low. The FAISS validity mask keeps a real `-1n` distinct from padding.
Use `take` for a projected Arrow batch in page order, including hits contributed
by another retriever with the same IDs. Keep the snapshot available until the last
page read. Build a fresh index for a later version.

The default snapshot token is `dataset.version`. Supply a shared `snapshot` token
when combining different datasets that have independent version counters.
Pass an `AbortSignal` as `signal` to the build, search and `take` calls to cancel
each stage. To use a static import, pass the `IndexFlat64` constructor in the
build options.

## Verify and measure

- `npm test` checks numerical boundaries, concurrent cancellation, snapshot alignment and 160 deterministic comparisons against a separate full sort.
- `npm run test:package` installs the archive, compiles a strict TypeScript consumer, runs the example and checks the installed command.
- `npm run test:search` uses ready-to-pack builds of lucene-typescript, faiss-typescript and qdrant-typescript. Set `LAKEFLOW_WORKSPACE` to their parent directory. It checks text and cosine retrieval across 257 exact IDs, visibility backfill and paginated results. It also compares two scoring methods with Qdrant's public query API.
- `npm run bench:search -- 50000` compares a page of ten with a full sort over three shuffled lists and checks that the results agree.

The ranking conventions follow [reciprocal rank fusion](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/reciprocal-rank-fusion), [Qdrant hybrid queries](https://qdrant.tech/documentation/search/hybrid-queries/) and [Weaviate relative score fusion](https://docs.weaviate.io/weaviate/concepts/search/hybrid-search).

## Sync from Iceberg or Delta

Use `sync` for a local search index that follows keyed inserts, corrections and deletes. Install the Lucene and FAISS peers described above. Use the matching LakeFlow connector and table reader. This example uses an existing Iceberg table with a unique `id` and a `description` column.

```ts
import { icebergChanges } from 'lakeflow/iceberg'
import { sync } from 'lakeflow/search'

const source = icebergChanges('./products', {
  keys: ['id'],
  initial: 'snapshot',
  maxCommits: 10,
})
const options = {
  source,
  checkpoint: 'products-search.sqlite',
  revision: 'descriptions-v1',
  text: (row: Record<string, unknown>) => String(row.description),
  vector: (row: Record<string, unknown>) => embed(String(row.description)),
}
let index = await sync(options)
while (index.hasMore) index = await sync(options)
console.log(index.snapshot, index.stats)
const page = index.search({ text: 'cold sensor', vector: await embed('cold sensor') })
```

Supply an embedding function as `embed` and keep its dimensions fixed. For Delta use `deltaChanges` from `lakeflow/delta` with the same options and enable change data feed for subsequent commits. Choose a separate SQLite file for each index. The cursor, lexical segments, vectors and document IDs share one SQLite transaction.

### Choose the work to repeat

- Each sync reads one batch of complete commits. `hasMore` indicates another available batch. Each document contributes its latest change. A delete removes it from both rankings.
- The default key is `row.id`. Supply `id: row => row.product_id` for a different unique column. Use a string or bigint for exact wide keys. Integer and string IDs remain distinct.
- Embeddings are reused when the projected text matches. For models with additional inputs, set `vectorKey` to a stable string covering every input. A change in the model, key or projection calls for a fresh checkpoint and revision.
- `stats.read` counts incoming changes. `indexed` counts replaced and inserted documents, `embedded` counts calls to the vector function, `deleted` counts removals, and `vectorBlocks` counts touched blocks of up to 512 slots.
- The source supplies the snapshot token. Pass `{ snapshot: pipeline.snapshot(stream) }` to `index.search` to verify agreement with a LakeFlow source. To compare against a fresh local build, supply its documents in ascending ID order, integers first and then strings. Sync uses this order for tied scores across updates and restarts.

### Recover and size the index

The SQLite checkpoint stores completed changes. If a worker exits during a write, the next sync resumes from the last committed cursor. Embedding callbacks run before the transaction and may repeat after an interruption. A competing commit asks the slower caller to retry. Readers already returned keep their original results.

Changed documents update Lucene postings and the affected cosine blocks. Opening a cold reader loads the index into memory, and exact vector queries scan the stored vectors. Reuse the source object and keep the previous result available for fast idle polls. Size the process for a complete reader and a change batch. Each additional retained reader can hold another snapshot.

A custom source supplies a stable `id`, `read(cursor)` and `snapshot(cursor)`. Return a fresh cursor with each new version, and complete committed rows in increasing bigint `_commit_version` order. Each key has one `insert`, `update_postimage` or `delete` per commit. The source validates its own table identity and history.

Run `npm run test:search` for the installed-package example, process interruption and clean-rebuild comparison.
