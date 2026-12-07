# Search and embeddings

Text and vector search use native Lance operators. Run the SQL below with the [interactive client](SQL.md#connect-with-the-cli), or send reads and updates separately through Flight SQL. In protected mode, users need `SELECT` on a table and `USAGE` on its namespace path. Its owner (or a member of the owning role) manages indexes.

## Full-text search

```sql
CREATE TABLE articles (id BIGINT, body VARCHAR);
INSERT INTO articles VALUES (1, 'Rust database engine'), (2, 'Distributed SQL analytics');
CREATE INDEX articles_body_fts ON articles USING INVERTED (body);

SELECT id, body, _score
FROM fts_search('articles', 'body', 'database')
ORDER BY _score DESC
LIMIT 10;

SELECT id, _score FROM fts_search('articles', 'body', 'databse', 1);
SELECT * FROM fts_indexes('articles');
CALL optimize_fts_index('articles', 'articles_body_fts');
```

`_score` is a BM25 score; higher is better. Search takes one text column and a nonempty literal query. The optional fourth argument is fuzziness (`0`, `1`, or `2`; default `0`). Exact matching can include appended rows not yet indexed; fuzzy matching requires full inverted-index coverage on the queried snapshot. After appends, inspect coverage, optimize the index, then issue a new query (or reprepare). SQL filters and limits operate on the scored matches; a SQL filter does not change the corpus used to score them. Fresh queries respect deletions. Remove the index with `CALL drop_fts_index('articles', 'articles_body_fts')`. This interface does not expose phrase, boolean-query, or analyzer configuration options.

In a scoped warehouse, `fts_indexes('articles')` lists inverted-index coverage only for a table you can read. It is a read query and does not require a journal or write opt-in. Scoped frontends can opt in separately to [inverted index creation](architecture/EMBEDDING_FRONTEND.md#opt-in-to-full-text-index-creation), [optimization](architecture/EMBEDDING_FRONTEND.md#opt-in-to-full-text-index-optimization), and [deletion](architecture/EMBEDDING_FRONTEND.md#opt-in-to-full-text-index-deletion). Each requires a request UUID. Vector index administration remains stock-only.

## Exact vector search

Use fixed-size arrays of `REAL` (`Float32`) with one dimension count per column:

```sql
CREATE TABLE points (id BIGINT, category VARCHAR, embedding REAL[2]);
INSERT INTO points VALUES
  (1, 'science', [1.0, 0.0]),
  (2, 'science', [0.8, 0.2]),
  (3, 'art', [0.0, 1.0]);

SELECT id, _distance
FROM vector_search('points', 'embedding', [1.0, 0.0], 'l2')
WHERE category = 'science'
ORDER BY _distance ASC NULLS LAST, id
LIMIT 5;
```

This form exposes a scored relation: SQL decides which rows to filter, sort, and limit. It is exact with or without a vector index. Simple ascending top-k queries with no secondary sort can use native Lance top-k execution without changing exact semantics. The explicit `id` sort in the example breaks distance ties.

Lower `_distance` is better. Choose `l2` (default, **squared** Euclidean), `cosine` (`1 − cosine similarity`), or `dot` (`1 − dot product`). The query must match the column dimension and contain finite values; a cosine query cannot be a zero vector. When using an embedding model, stored and query vectors must come from the same embedding space, not just have the same size.

## Approximate vector search

```sql
CREATE INDEX points_vector_idx ON points USING IVF_FLAT (embedding)
WITH (num_partitions = 1, metric = 'l2');

SELECT id, _distance
FROM vector_search_ann('points', 'embedding', [1.0, 0.0], 'l2', 1)
WHERE category = 'science'
ORDER BY _distance ASC NULLS LAST
LIMIT 5;

SELECT * FROM vector_indexes('points');
CALL optimize_vector_index('points', 'points_vector_idx');
```

The last argument is `nprobes`, the number of IVF partitions to search. The one-partition example is for a tiny table. On larger data, probing fewer partitions may reduce work but miss closer neighbors. The index metric must match the search metric, and only one vector index per column is supported. Appended rows remain searchable before manual optimization. Remove the index with `CALL drop_vector_index('points', 'points_vector_idx')`.

The five-argument form requires a local `ORDER BY _distance ASC NULLS LAST` and a literal `LIMIT`. The limit plus offset may not exceed 10,000. Simple source filters within this bound apply before neighbor selection. Unsupported shapes, such as secondary sorting inside the bound, are rejected. To join approximate results with other data, put the bounded SQL above in a subquery or CTE, then join its results. Filtering or joining **after** that boundary does not refill the neighbor list. A native text or vector scan uses one executor partition per search branch; the surrounding SQL may still be distributed.

### Check and maintain coverage

In stock mode, `fts_indexes('table')` lists index metadata and coverage, and `vector_indexes('table')` lists vector indexes only. Scoped sessions expose inverted indexes through `fts_indexes('table')`, not `vector_indexes`. `table_version` identifies the inspected snapshot. `indexed_rows` and `unindexed_rows` count live rows in covered and uncovered fragments, not postings or non-NULL vectors. The fragment counts describe the same coverage at fragment granularity. An append can increase the uncovered count; an optimize can bring it back to zero. There is no background index creation or optimization. In scoped mode, table owners can run `CALL optimize_fts_index('table', 'index')` only when the host [opts in](architecture/EMBEDDING_FRONTEND.md#opt-in-to-full-text-index-optimization). It requires a request UUID; use a new one for optimization after later appends. To switch the metric for an ANN column in stock mode, drop the old vector index and create a new one. For relevance or recall checks, compare ANN results with exact search at the same metric on unchanged data.

### Existing fixed-k applications

The older forms `vector_search(table, column, query, k [, metric [, filter]])` and `vector_search_ann(table, column, query, k, metric, nprobes [, filter])` still work. They choose neighbors **before** any outer SQL `WHERE`. The optional `filter` string is a predicate on source columns evaluated before neighbor selection; it accepts simple comparisons and Boolean combinations, not arbitrary subqueries or functions. `k` is a literal from 1 to 10,000. Prefer the SQL-composable examples above for new applications; switching forms changes where filtering and limiting happen.

## Generate embeddings in SQL

The built-in `embed` function is available in ordinary serving mode, not by default in protected mode. Set `OPENAI_API_KEY` on every executor and configure the same profile on the server and executors:

```dotenv
EMBEDDING_PROVIDER=openai
EMBEDDING_MODEL=text-embedding-3-small
EMBEDDING_DIMENSIONS=1536
```

The supported models are `text-embedding-3-small` and `text-embedding-3-large`. Set the same model and dimensions everywhere and match the vector column width. The other profile settings are `EMBEDDING_PROFILE_VERSION` (default `1`), `EMBEDDING_MODE` (`document`), and `EMBEDDING_CACHE_SCOPE` (`development`). These are part of cache identity; they are not per-query switches. Provision a PostgreSQL cache database and use the [connection settings](CONFIGURATION.md#storage-and-postgresql) on every worker. The cache stores embeddings keyed by profile and exact text; it is not the vector search index. The embedding runtime loads `.env`; keep secrets out of SQL and plans.

```sql
CREATE TABLE documents (id BIGINT, body VARCHAR, embedding REAL[1536]);
INSERT INTO documents SELECT id, body, embed('default', body) FROM articles;

SELECT id, body, _distance
FROM vector_search('documents', 'embedding', embed('default', 'database engine'), 'cosine')
ORDER BY _distance ASC NULLS LAST
LIMIT 5;
```

The example uses `articles` from the full-text walkthrough. Start with a small batch if you are enabling a paid provider for the first time. A non-NULL input must contain non-whitespace text and fit in 4,096 UTF-8 bytes; NULL produces NULL. The built-in worker uses batches of up to 64 inputs. Inline search accepts `embed('default', 'literal query text')`, not a correlated column or subquery, and embeds it once per search task execution. Cache hits do not call the provider, and the cache has no automatic expiry. A cache or profile mismatch error should be fixed in configuration rather than bypassed. Bump `EMBEDDING_PROFILE_VERSION` when the output changes, and regenerate stored vectors before searching them in a different embedding space. Provider requests may incur charges; interrupted calls can be repeated on retries. For another provider, see [the embedding extension API](architecture/QUERY_EXTENSIONS.md#bring-your-own-embedding-provider).
