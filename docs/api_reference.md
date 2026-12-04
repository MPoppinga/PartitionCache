# PartitionCache API Reference

This document provides a comprehensive reference for the PartitionCache Python API, including all public functions, classes, and their usage patterns.

## Module Structure

```
partitioncache/
├── __init__.py           # Main API exports
├── apply_cache.py        # Cache application functions
├── query_processor.py    # Query processing utilities
├── queue.py             # Queue operations
├── cache_handler/       # Cache backend implementations
├── queue_handler/       # Queue provider implementations
└── db_handler/          # Database abstraction layer
```

## Core API Functions

### Cache Management

#### `create_cache_helper(cache_type: str, partition_key: str, datatype: str | None, **kwargs) -> PartitionCacheHelper`

Creates a cache helper with automatic validation and configuration.

**Parameters:**
- `cache_type` (str): Backend type (`postgresql_array`, `redis_set`, etc.)
- `partition_key` (str): Default partition key name
- `datatype` (str | None): Data type (`integer`, `float`, `text`, `timestamp`). Can be `None` if the partition key is already registered.
- `**kwargs`: Additional configuration options (e.g., bitsize for bit handlers)

**Returns:**
- `PartitionCacheHelper`: Configured cache helper instance

**Example:**
```python
import partitioncache

# PostgreSQL array backend with integer partitions
cache = partitioncache.create_cache_helper(
    "postgresql_array", 
    "user_id", 
    "integer"
)

# Redis backend with text partitions
cache = partitioncache.create_cache_helper(
    "redis_set",
    "city_name", 
    "text"
)

# RocksDB with all datatype support
cache = partitioncache.create_cache_helper(
    "rocksdict",
    "timestamp_bucket",
    "timestamp"
)
```

#### `list_cache_types()`

Lists all available cache backends and their datatype support.

**Returns:**
- `Dict[str, List[str]]`: Backend names mapped to supported datatypes

**Example:**
```python
backends = partitioncache.list_cache_types()
print(backends)
# {
#   'redis_set': ['integer', 'text'],
#   'redis_bit': ['integer'],
#   'redis_roaringbit': ['integer'],
#   'rocksdict': ['float', 'geometry', 'integer', 'text', 'timestamp'],
#   'rocksdict_roaringbit': ['integer'],
#   'postgresql_array': ['float', 'integer', 'text', 'timestamp'],
#   'postgresql_bit': ['integer'],
#   'postgresql_roaringbit': ['integer'],
#   'postgis_bbox': ['geometry'],
#   'rocksdb_set': ['integer', 'text'],  # only when RocksDB is installed
#   'rocksdb_bit': ['integer']           # only when RocksDB is installed
# }

# Check if backend supports datatype
if 'float' in backends['postgresql_array']:
    print("PostgreSQL array supports float datatypes")
```

**Note:** `get_cache_handler()` additionally accepts the backends `duckdb_bit` and `rocksdict_h3_grouped`, which are not listed by `list_cache_types()`.

### Query Processing

> **Premise of the variants.** Without `skip_partition_key_joins`, the variants of a query over several tables
> assume that all its tables carry the same partition key value: a variant over two tables gets the key equality
> (`t1.<key> = t2.<key>`) added, and the keys of a variant over one table restrict the whole query. A query that does
> not join its tables on the partition key is therefore treated as if it did; this is right only if every match lies
> within one partition. A table that never relates its key to another table's is reported with the warning
> `Table '<alias>' (<table>) does not use partition key '<key>'`. A query that states something else about the keys
> of two tables (`k1.<key> < k2.<key>`, `a.<key> = b.<key> + 1`) contradicts the premise and gets no variants. For
> queries whose tables have keys of their own (spatial and temporal keys, self-joins across partitions), set
> `skip_partition_key_joins=True`.

#### `get_partition_keys(query: str, cache_handler: AbstractCacheHandler, partition_key: str, min_component_size=2, canonicalize_queries=False, follow_graph: bool = True, auto_detect_partition_join: bool = True, partition_join_table: str | None = None, bucket_steps: float = 1.0, add_constraints: dict[str, str] | None = None, remove_constraints_all: list[str] | None = None, remove_constraints_add: list[str] | None = None, skip_partition_key_joins: bool = False, geometry_column: str | None = None, max_conditions_removed: int | None = None, protected_patterns: list[str] | None = None)`

Retrieves cached partition keys for a query with comprehensive statistics.

**Parameters:**
- `query` (str): SQL query to analyze
- `cache_handler` (AbstractCacheHandler): Cache backend instance
- `partition_key` (str): Partition column name
- `min_component_size` (int): The minimum number of tables in the partial queries.
- `canonicalize_queries` (bool): If True, the query is canonicalized before hashing.
- `follow_graph` (bool): If True, only connected partial queries are considered (default: True)
- `auto_detect_partition_join` (bool): Whether to auto-detect partition-join tables (default: True)
- `partition_join_table` (str | None): Explicitly specified partition-join table alias or name
- `bucket_steps` (float | dict | list): Step size for normalizing distance conditions (default: 1.0). A dict `{pattern: step}` buckets every numeric comparison whose expression contains the pattern (case-insensitive substring, first match wins), also plain columns, negative bounds and the `ST_DWithin` radius (pattern matched against the call), e.g. `{"alt_max": 500, "vrate": 1}`. A list of numbers and dicts adds one bucketed variant set per level, e.g. `[{"alt_max": 500}, {"alt_max": 2000}]`. Bounds are always rounded outward, so the variants only loosen the query.
- `keep_all_attributes` (bool): If True, probe only the variants that population (`generate_all_query_hash_pairs`) creates by default, not also those with single-table attribute conditions removed: fewer hashes and faster variant generation, fewer hits (default: False)
- `add_constraints` (dict[str, str] | None): Dict mapping table names to constraints to add
- `remove_constraints_all` (list[str] | None): List of attribute names to remove from all query variants
- `remove_constraints_add` (list[str] | None): List of attribute names to remove, creating additional variants
- `skip_partition_key_joins` (bool): Spatial mode — generate query variants without partition-key equijoins (default: False). Without temporal or spatial parameters, only the variants that select the key of the restricted alias (the p0 alias) are looked up, since the other aliases hold their own keys; if that alias is no plain table of the query, the query runs uncached (`uncached_reason: no_key_source`).
- `temporal_bucket_width`, `temporal_column`, `dilation_buckets`: Temporal dilation for time-bucket partition keys, see [Temporal dilation](#temporal-dilation-temporal_bucket_width-temporal_column)
- `geometry_column` (str | None): Geometry column for spatial variant generation
- `max_conditions_removed` (int | None): Upper bound on the number of conditions removed when generating reduced variants
- `protected_patterns` (list[str] | None): Condition substrings that must never be removed

**Returns:**
- `Tuple[Set, int, int]`: (partition_keys, subqueries_generated, cache_hits)

**Example:**
```python
import partitioncache

cache = partitioncache.create_cache_helper("postgresql_array", "user_id", "integer")

# Check for cached partition keys
partition_keys, subqueries, hits = partitioncache.get_partition_keys(
    query="SELECT * FROM orders WHERE status = 'pending'",
    cache_handler=cache.underlying_handler,
    partition_key="user_id"
)

print(f"Found {len(partition_keys)} partition keys")
print(f"Cache hits: {hits}/{subqueries} subqueries")
```

#### `get_partition_keys_lazy(query, cache_handler, partition_key, ...)`

Same parameters as `get_partition_keys`, but instead of materializing the partition keys it returns a lazy SQL subquery that computes the intersection inside the database. Requires a lazy-capable backend (`AbstractCacheHandler_Lazy`). Used internally by `apply_cache_lazy()`.

**Returns:**
- `Tuple[str | None, int, int]`: (lazy_subquery, subqueries_generated, cache_hits)

#### `extend_query_with_partition_keys(query: str, partition_keys: set[int] | set[str] | set[float] | set[datetime], partition_key: str, method: Literal["IN", "VALUES", "TMP_TABLE_JOIN", "TMP_TABLE_IN", "UNLOGGED_TABLE_JOIN"] = "IN", p0_alias: str | None = None, analyze_tmp_table: bool = True, auto_detect_partition_join: bool = True, partition_join_table: str | None = None)`

Optimizes a query by adding partition key restrictions.

**Parameters:**
- `query` (str): Original SQL query
- `partition_keys` (set[int] | set[str] | set[float] | set[datetime]): Partition keys to restrict to
- `partition_key` (str): Partition column name
- `method` (Literal["IN", "VALUES", "TMP_TABLE_JOIN", "TMP_TABLE_IN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN"]): Optimization method
- `p0_alias` (str | None): The alias of the table to use for the partition key. `None` detects it (`find_p0_alias`); the JOIN methods join the key table to this table only.
- `analyze_tmp_table` (bool): Whether to create index and analyze. (only for temporary table methods)
- `join_every_table` (bool, default `False`): `TMP_TABLE_JOIN` and `UNLOGGED_TABLE_JOIN` only. Joins the key table to every table of the `FROM`/`JOIN` list instead of the p0 table. Raises `ValueError` unless every table is connected to the others by equalities on the partition key (`a.key = b.key`, not under `OR`); only then is it equivalent to joining the p0 table.
- `isolate_key_table_join` (bool, default `False`): `TMP_TABLE_JOIN` and `UNLOGGED_TABLE_JOIN` only (others raise `ValueError`). Writes the key table's side of the join as `ON COALESCE(tmp_<alias>.<key>, tmp_<alias>.<key>) = <alias>.<key>`. The rows are those of the plain join for every key type: the key table holds no NULL, and `COALESCE(k, k)` keeps the column's type. See [The JOIN methods and the equivalence class](#the-join-methods-and-the-equivalence-class) for when to use it. Combines with `join_every_table` (every join is written so) and with `fold_key_subqueries` (the folded key table is joined so).
- `auto_detect_partition_join` (bool): Whether to auto-detect partition-join tables when resolving the target alias (default: True)
- `partition_join_table` (str | None): Explicitly specified partition-join table alias or name

**Returns:**
- `str`: Optimized SQL query

**Example:**
```python
# Original query
query = "SELECT * FROM users WHERE age > 25"
partition_keys = {1, 5, 10, 15, 20}

# Add partition restrictions
optimized = partitioncache.extend_query_with_partition_keys(
    query=query,
    partition_keys=partition_keys,
    partition_key="user_id",
    method="IN"
)

print(optimized)
# SELECT * FROM users WHERE age > 25 AND user_id IN (1, 5, 10, 15, 20)
```

#### The JOIN methods and the equivalence class

In a query whose tables are all equated on the partition key (`a.key = f1.key AND a.key = f2.key ...`), PostgreSQL keeps one equivalence class for the key. The JOIN methods' key table joins that class with `tmp.k = a.key`, so the planner may join it to any table of the class, not only to the restricted one, and estimates each equality through it as `1 / max(n_distinct)` of the two sides. If the restricted table is a unique list of keys and the other tables' `n_distinct` on the key is underestimated (common for large tables, where it comes from a sample), the equalities through a smaller key table become less selective than those through the list, the error compounds with every alias, and the estimate of the restricted query can be far larger than that of the unrestricted one. The planner then applies the key table last and the restricted query can be slower than without the cache.

- `isolate_key_table_join=True` (`--isolate-key-table-join`) keeps the key table out of the class: it is joined to the table it is written next to, can drive an index scan of that table, and its selectivity comes from that table's statistics, as with the `*_IN` methods. Use it when the restricted table is unique on the key and larger than the key table.
- Otherwise it can over-estimate: PostgreSQL has no statistics for `COALESCE(k, k)` and assumes 200 distinct values, so on a restricted table with fewer distinct keys than the key table the estimate grows instead. Prefer the `*_IN` methods there; they restrict through a semi-join, which only filters.
- What it gives up: PostgreSQL no longer derives the key restriction for the other tables of the class from the key table, so a plan that reaches another table's index on the key through the key table is not available, unless `join_every_table=True` joins the key table to every table (each join written so).
- The effect is PostgreSQL's. The option is accepted for every `sql_dialect`; on other engines only the text of the condition changes.
- Correcting the statistics also helps, outside the library: `ALTER TABLE <table> ALTER COLUMN <key> SET (n_distinct = <value>)`, then `ANALYZE`.

> **Executing temp-table methods (`TMP_TABLE_IN` / `TMP_TABLE_JOIN`).** These methods return a
> **multi-statement script**: `CREATE TEMPORARY TABLE ... ON COMMIT DROP; INSERT ...; ANALYZE ...; SELECT ...`.
> The temp table uses `ON COMMIT DROP`, so the **entire script must run in a single transaction** — otherwise
> the table is dropped right after `CREATE` (and never reclaimed if you split statements across separate
> autocommit transactions). Because the final `SELECT` is the *last* statement, a plain `fetchall()` after
> `cursor.execute(script)` reads the first statement (`CREATE TABLE`, no rows); walk `cursor.nextset()` to the
> last result set instead. The library's `PostgresDBHandler.execute` does this for you (see
> `partitioncache.db_handler.postgres.fetch_final_result_set`). Minimal pattern with a raw psycopg cursor:
>
> ```python
> from partitioncache.db_handler.postgres import fetch_final_result_set
>
> with conn.cursor() as cur:           # one execute() == one transaction
>     cur.execute(optimized)           # the multi-statement script
>     rows = fetch_final_result_set(cur)  # rows of the final SELECT; temp table auto-dropped on commit
> ```

> **`UNLOGGED_TABLE_JOIN` (PostgreSQL only).** Like `TMP_TABLE_JOIN`, but the key table is an unlogged table
> (`partitioncache_unl_<hex>`, always with index and `ANALYZE`), which parallel workers can read; they cannot
> read temporary tables. The script drops the table itself: it ends with `DROP TABLE IF EXISTS ...` after the
> `SELECT`, so the rows are in the last result set that has rows (`fetch_final_result_set`). Execute the script
> as ONE string, as for the temporary-table methods: it then runs in one transaction, also under autocommit, and
> an error before the `DROP` rolls the `CREATE` back, so no table is left behind. The eager and the lazy
> function both offer the method.
> Privileges: `CREATE UNLOGGED TABLE` needs `CREATE` on the first schema of the `search_path` (since
> PostgreSQL 15, `public` no longer grants it to every role), while temporary tables only need `TEMP`.
> Without it the enhanced script fails when it runs.

> **Output of the JOIN methods (`TMP_TABLE_JOIN`, `UNLOGGED_TABLE_JOIN`).** The key table is joined into the
> query as `tmp_<alias>`, so `SELECT *` also returns its key column. Its column is
> named `partition_key` (eager) or like the partition key (lazy); when the query references a column of that
> name unqualified, in `USING`, or has a `NATURAL` join, the column is named `pcache_key` instead, so the
> reference stays unambiguous. Select the columns explicitly, or use an `IN` method, where the output must not change.

> **`UNLOGGED_TABLE_IN` (PostgreSQL only).** `TMP_TABLE_IN` with the same unlogged key table: the restriction is
> `alias.key IN (SELECT partition_key FROM partitioncache_unl_<hex>)`, and the script ends with the `DROP`, as for
> `UNLOGGED_TABLE_JOIN`.

> **`planner_collapse_limit=N`** (script methods `TMP_TABLE_*` and `UNLOGGED_TABLE_*`, PostgreSQL only; every
> extension and apply function, `populate_query_variants`, `pcache-monitor --planner-collapse-limit`,
> `pcache-add --planner-collapse-limit`). The script begins with `SET LOCAL join_collapse_limit = N;` and
> `SET LOCAL from_collapse_limit = N;` (`geqo` is not touched). Executed as one string, the settings apply to the
> script's `SELECT` and end with its transaction, also under autocommit. Other methods and dialects raise
> `ValueError`; an empty key set (a single statement) gets no settings.

> **`fold_key_subqueries`** (key-table methods `TMP_TABLE_*` and `UNLOGGED_TABLE_*`; the extension and apply
> functions; default `False`). Conditions `<alias>.<key> IN (<subquery>)` or `= ANY (<subquery>)` on the restricted
> alias, or on one tied to it by key equalities, move into the key table. The table keeps the keys for which the
> condition is TRUE, and the condition leaves the statement, so the planner sees one table of measured size instead
> of the subquery.
> - Folded only: top-level conjuncts of the outer WHERE (never `NOT IN` or under `OR`), uncorrelated, deterministic
>   subqueries without `LIMIT`, in a query without bind parameters. An unqualified column of the subquery must bind
>   inside it: decided with `fold_column_resolver` (`catalog_column_resolver(execute, sql_dialect)` reads the
>   catalog; population and pcache-monitor build one on the queried database), or stated with
>   `fold_assume_inner_columns=True` (on PostgreSQL a wrong statement fails the script, it does not change the rows);
>   else the condition stays.
> - `True` folds for integer and decimal keys; `"any_key_type"` also for text and timestamp keys, when the key column
>   compares like the key table (no `char(n)`, special collation, domain); float keys never fold.
> - `extend_query_with_partition_keys_lazy` needs `partition_datatype` for it (`apply_cache_lazy` reads it from the
>   cache handler).
> - Also in `restrict_with_cache` / `populate_query_variants` and as `pcache-monitor --fold-key-subqueries` /
>   `pcache-add --fold-key-subqueries`: a restricted variant returns the same keys with and without folding, so the
>   stored entries do not change.
> - The key table is `<keys> INTERSECT <subquery> ...` on PostgreSQL, with the keys as a MATERIALIZED CTE and the
>   table in the keys' type; SQLite and DuckDB filter with IN; other dialects raise `ValueError`.
> - Design and equivalence argument: [fold_key_subqueries.md](fold_key_subqueries.md).

> **Key table types.** Key tables for integer keys are `INT`/`BIGINT`, as before. Key tables for all other keys
> (decimal, float, text, timestamp; on the lazy path: a cache datatype other than `integer`) are created in the
> type of the key column and filled with untyped literals (eager) or the lazy keys. On PostgreSQL the type has no
> length or precision modifier (`CREATE ... AS SELECT (array_agg(p0.<key>))[1] ... WHERE false HAVING false`:
> `varchar(4)` becomes `varchar`, `char(5)` `bpchar`, `numeric(10,2)` `numeric`), so a key the column could not hold
> (too long, out of range) matches no row instead of failing the script; a domain keeps its own constraints, and a
> key it rejects fails the script. SQLite and DuckDB use `SELECT p0.<key> ... LIMIT 0`. The INSERT converts the keys as the column's own comparison with an `IN` literal would.
> A typed key list compares differently: a `char(n)` column reads back padded keys (`'k1   '`) that matched no row
> as text, and a `real` (float4) column reads back the double nearest to its text, which matched no row in double
> precision.
> - The p0 alias must name a plain table for these methods (not a subquery or CTE); otherwise they raise
>   `ValueError` and `IN` is the way. `extend_query_with_partition_keys_lazy` without `partition_datatype` keeps the
>   integer scripts; `apply_cache_lazy` and population pass the cache's datatype.
> - **`VALUES`** cannot take the column's type. It refuses float keys (`ValueError`), and on PostgreSQL a list of
>   string keys raises at execution for a `char(n)` column (`... needs method IN or a key-table method`) instead
>   of returning no rows. The lazy **`IN_SUBQUERY`** raises the same way for a `char(n)` column (text datatype) and
>   a `real` column (float datatype). Text and double precision columns are not affected.
>   Population and `pcache-monitor` run float-key variants unrestricted with `VALUES` and count them (`float_keys`).
> - With folded subqueries (`fold_key_subqueries`), the keys go through a staging table of the column's type first,
>   so the folded `INTERSECT` compares in that type too.
> The keys of `IN` and `VALUES` are literals of their type as well: integers and decimals as numbers, timestamps as
> `CAST('...' AS TIMESTAMP|TIMESTAMPTZ)` in PostgreSQL and DuckDB (as string literals they made a `VALUES` list a
> text column), strings as escaped string literals. Float keys stay string literals, which `IN` converts to the
> column's type. A timezone-aware key compared with a `timestamp` column (no time zone) is converted through the
> session time zone in every method. SQLite keeps timestamps as strings, which it stores as text, and writes
> infinity as `9e999`.

#### `extend_query_with_partition_keys_lazy(query: str, lazy_subquery: str, partition_key: str, method: Literal["IN_SUBQUERY", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN"] = "IN_SUBQUERY", p0_alias: str | None = None, analyze_tmp_table: bool = True, auto_detect_partition_join: bool = True, partition_join_table: str | None = None, sql_dialect: str = "postgres")`

Lazy counterpart to `extend_query_with_partition_keys`: integrates a lazy SQL subquery (as returned by `get_partition_keys_lazy()`) into the query instead of a materialized key set. `p0_alias` and `join_every_table` behave as there.

**Returns:**
- `str`: Extended SQL query

#### `apply_cache_lazy(query: str, cache_handler: AbstractCacheHandler_Lazy, partition_key: str, method: str = "IN_SUBQUERY", ..., sql_dialect: str = "postgres", geometry_column: str | None = None, buffer_distance: float | None = None, **kwargs)`

**Recommended** - High-performance cache application with lazy evaluation. Supports spatial mode.

**Parameters:**
- `query` (str): SQL query to optimize
- `cache_handler` (AbstractCacheHandler_Lazy): Cache backend instance
- `partition_key` (str): Partition column name
- `method` (Literal["IN_SUBQUERY", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN"]): Integration method
- `p0_alias` (str | None, optional): Table alias for cache restrictions
- `join_every_table` (bool, optional): JOIN methods only: join the key table to every table instead of the p0 table; see `extend_query_with_partition_keys` (default: False)
- `isolate_key_table_join` (bool, optional): JOIN methods only: write the key table's side of the join as `COALESCE(k, k)`; see `extend_query_with_partition_keys` (default: False)
- `max_restriction_keys` (int | None, optional): A restriction with more partition keys than this is not applied, and the statistics carry `uncached_reason: "weak_restriction"`. A cached key set is a superset of the keys the query needs, so the result is the same. `apply_cache_lazy` counts the keys with one extra query and needs a PostgreSQL handler for it; with other lazy handlers the restriction is applied. (default: None, always applied)
- `min_component_size` (int, optional): Minimum size of query components to consider for cache lookup (default: 2)
- `canonicalize_queries` (bool, optional): Whether to canonicalize queries before hashing (default: False)
- `follow_graph` (bool, optional): Whether to follow the query graph for generating variants (default: True)
- `analyze_tmp_table` (bool, optional): Enable temp table analysis (default: True)
- `sql_dialect` (str, optional): sqlglot dialect used to parse and render the query (default: `"postgres"`; use `"duckdb"` for DuckDB queries). The spatial mode (`geometry_column`) supports PostgreSQL only and raises `ValueError` for another dialect
- `use_p0_table` (bool, optional): Rewrite the query to use a p0 table/star-schema (default: False)
- `p0_table_name` (str | None, optional): Name of the p0 table. Defaults to `{partition_key}_mv`
- `auto_detect_partition_join` (bool, optional): Whether to auto-detect partition-join tables (default: True)
- `partition_join_table` (str | None, optional): Explicitly specified partition-join table alias or name
- `bucket_steps` (float | dict | list, optional): Step size for normalizing distance conditions (default: 1.0); per-attribute dict and levels as for `get_partition_keys`
- `keep_all_attributes` (bool, optional): Probe only the variants population creates by default (default: False), see `get_partition_keys`
- `add_constraints` (dict[str, str] | None, optional): Dict mapping table names to constraints to add
- `remove_constraints_all` (list[str] | None, optional): List of attribute names to remove from all query variants
- `remove_constraints_add` (list[str] | None, optional): List of attribute names to remove, creating additional variants
- `max_conditions_removed` (int | None, optional): Upper bound on the number of conditions removed when generating reduced variants (default: None)
- `protected_patterns` (list[str] | None, optional): Condition substrings that must never be removed (default: None)
- `skip_partition_key_joins` (bool, optional): Spatial mode — generate query variants without partition-key equijoins (default: False). Without temporal or spatial parameters, only the variants that select the key of the restricted alias (the p0 alias) are looked up, since the other aliases hold their own keys; if that alias is no plain table of the query, the query runs uncached (`uncached_reason: no_key_source`).
- `temporal_bucket_width`, `temporal_column`, `dilation_buckets` (optional): Temporal dilation for time-bucket partition keys, see below
- `geometry_column` (str | None, optional): Enables spatial mode. Uses this geometry column for variant SELECT clauses and spatial filter. Requires a spatial cache handler with `get_spatial_filter_lazy()` method. Sound for point geometries only, see [Spatial buffer](#spatial-buffer-buffer_distance).
- `buffer_distance` (float | None, optional): Buffer distance for the spatial filter, see [Spatial buffer](#spatial-buffer-buffer_distance).
- `spatial_method` (Literal["SUBDIVIDE_INLINE", "SUBDIVIDE_TMP_TABLE", "DUMP_TMP_TABLE", "DUMP_CTE"], optional): Strategy for applying the spatial filter (default: "SUBDIVIDE_TMP_TABLE")
- `subdivide_max_vertices` (int, optional): Maximum vertices per subdivided filter geometry (default: 256)
- `cost_estimator` (Callable[[str], float | None] | None, optional): Returns the planner cost of a query without executing it, e.g. `PostgresDBHandler.estimate_cost`. Only used together with `min_query_cost` (default: None)
- `min_query_cost` (float | None, optional): Skip the cache when the estimated cost of the original query is below this value — see [Cost gate](#cost-gate-min_query_cost) (default: None, gate off)

**Returns:**
- `Tuple[str, Dict]`: (enhanced_query, statistics). With `min_query_cost` set, the statistics also contain `cost_gated` (1 if the cache was skipped) and `query_cost` (rounded estimate, when available)
- SQL the cache cannot parse or rewrite never fails the query: it is returned unchanged with a warning, and the statistics contain `sql_error: 1` (also for `apply_cache`). This covers sqlglot errors, `RecursionError` (very deeply nested SQL) and `IndexError` (SQL shapes the variant generator does not expect, e.g. no FROM clause). Configuration errors (`ValueError`, e.g. a handler without lazy support) and cache backend errors still raise.

**Example:**
```python
# Best-performance approach
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query="SELECT * FROM orders o WHERE status = 'pending'",
    cache_handler=cache.underlying_handler,
    partition_key="user_id",
    method="TMP_TABLE_IN",
    p0_alias="o"
)

print(f"Cache performance: {stats['cache_hits']}/{stats['generated_variants']}")
print(f"Query enhanced: {stats['enhanced']}")

# Execute enhanced query directly
# enhanced_query contains complete optimized SQL
```

**Spatial Mode Example:**
```python
# Spatial cache application with PostGIS H3 handler
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query="SELECT * FROM poi AS p1 WHERE p1.type = 'restaurant'",
    cache_handler=spatial_cache_handler,
    partition_key="spatial_h3",
    geometry_column="geom",
    buffer_distance=500.0,  # meters
    min_component_size=1,
)

if stats['enhanced']:
    print(f"Query enhanced with spatial filter ({stats['cache_hits']} cache hits)")
```

**Performance Benefits:**
- Lazy SQL subquery evaluation
- Optimal database query plan integration

**Integration Methods:**

```python
# Method 1: Direct subquery integration (fastest for simple queries or a low number of partitions)
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query="SELECT * FROM products WHERE category = 'electronics'",
    cache_handler=cache.underlying_handler,
    partition_key="store_id",
    method="IN_SUBQUERY"
)

# Method 2: Temporary table with IN clause (best for complex queries or a high number of partitions)
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query="SELECT * FROM products WHERE category = 'electronics'",
    cache_handler=cache.underlying_handler,
    partition_key="store_id",
    method="TMP_TABLE_IN",
    analyze_tmp_table=True  # Enables indexing and statistics
)

# Method 3: Temporary table with JOIN (best for large result sets)
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query="SELECT p.*, s.name FROM products p JOIN stores s ON p.store_id = s.id",
    cache_handler=cache.underlying_handler,
    partition_key="store_id",
    method="TMP_TABLE_JOIN"
)
```

#### Cost gate (`min_query_cost`)

For cheap queries the cache overhead (variant generation, cache lookup, temp table) exceeds what the restriction can save. `apply_cache_lazy` and `apply_cache` can therefore ask the database planner first and return the query unchanged when its estimated cost is below `min_query_cost`. The check runs before variant generation, so a gated query costs one `EXPLAIN` only.

```python
from partitioncache.db_handler.postgres import PostgresDBHandler

data_db = PostgresDBHandler(host, port, user, password, dbname)  # the data database, not the cache database
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query=query,
    cache_handler=cache.underlying_handler,
    partition_key="user_id",
    cost_estimator=data_db.estimate_cost,
    min_query_cost=10_000,  # calibrate per installation, see below
)
if stats.get("cost_gated"):
    print(f"cache skipped, planner cost {stats['query_cost']}")
```

- `estimate_cost` is implemented for PostgreSQL (`EXPLAIN (FORMAT JSON)`, `Plan.Total Cost`) and MySQL (`EXPLAIN FORMAT=JSON`, `query_block.cost_info.query_cost`). DuckDB, SQLite and MariaDB return `None` — they expose no scalar cost — and the cache is applied as usual. Any callable with the same signature works as `cost_estimator`.
- Cost units are planner units, not milliseconds, and depend on `seq_page_cost`/`random_page_cost`; the threshold has to be calibrated per installation and workload, e.g. by comparing `estimate_cost` of representative queries with their measured runtime with and without the cache.
- The gate only catches queries that are cheap *according to the planner*. Planner over-estimates (a query estimated expensive that finishes in milliseconds) pass the gate and get the cache as before; large cached key sets and bad plans for the enhanced query are not covered.
- A failing estimator, or one that returns something other than a finite number, is logged and the cache is applied; `min_query_cost` without `cost_estimator` raises `ValueError`.
- Every query that is not gated pays for the `EXPLAIN` on the data connection: the statement plus BEGIN/ROLLBACK (or SAVEPOINT/ROLLBACK TO when the caller has a transaction open).
- `PostgresDBHandler.estimate_cost` runs the `EXPLAIN` in a transaction (or savepoint) that is always rolled back, so it does not commit or abort a transaction the caller has open, and it rejects text that contains more than one statement. MySQL returns `None` for plans without a top-level cost, such as `UNION`.

#### Temporal dilation (`temporal_bucket_width`, `temporal_column`)

When the partition key is a time bucket (e.g. `w = ts / 3600`), a correlation query such as "a failed logon followed by a successful one within 20 minutes" can match two rows in adjacent buckets. Intersecting the cached bucket sets would drop such pairs. With temporal dilation, `get_partition_keys`, `get_partition_keys_lazy`, `apply_cache` and `apply_cache_lazy` widen each cached set by `k` buckets before intersecting them.

```python
enhanced_query, stats = partitioncache.apply_cache_lazy(
    query="SELECT a.id, b.id FROM events a, events b WHERE a.kind = 'fail' AND b.kind = 'ok' AND b.ts BETWEEN a.ts AND a.ts + 1200",
    cache_handler=cache.underlying_handler,
    partition_key="w",
    temporal_bucket_width=3600,  # width of one bucket, in the unit of ts
    temporal_column="ts",        # the column the bucket is derived from
)
```

- `k = ceil(window / temporal_bucket_width)`. The window is read only from conditions on `alias.temporal_column`: `BETWEEN`, `ABS(a.ts - b.ts) <= W`, or a lower and an upper bound in separate conditions. A difference bounded on one side only (`b.ts <= a.ts + 1200`) does not count. Chained windows add up.
- If two aliases of the partition key's table are not bounded in time against each other, no `k` is sound: the query runs without the cache (no partition keys, no restriction).
- When a temporal query runs without the cache, the statistics of `apply_cache` and `apply_cache_lazy` say why in `uncached_reason`: `temporal_unbounded` (as above), `no_dilated_lazy` (a lazy call on a handler without a dilated intersection) or `non_integer_key`. The reason is also logged as a warning.
- `dilation_buckets` sets `k` directly instead (`0` turns dilation off, which can lose rows).
- Only numeric time columns (e.g. epoch seconds) give a window; a bound written with `INTERVAL` is not read, so such queries run without the cache.
- `use_p0_table` is ignored for a temporal key: its join `alias.w = p0.w` would put all aliases into the same bucket.
- A temporal key gets its variants without partition key joins (`t1.w = t2.w`), which would drop pairs across a bucket boundary. Population must do the same, or the variant hashes differ and the cache is never hit: pass `skip_partition_key_joins=True` to `generate_all_query_hash_pairs`, or list the key in `--skip-partition-key-joins` of `pcache-add` and `pcache-monitor`.
- Dilated intersections are implemented in SQL for `postgresql_array` and `postgresql_bit`; the non-lazy API falls back to a Python intersection for other handlers with integer keys. A lazy call on a handler without a dilated intersection, and non-integer keys, run without the cache.
- Dilation inflates each cached set by up to `2k + 1` buckets. A bucket width at least as large as the typical window keeps `k` at 1.

#### Spatial buffer (`buffer_distance`)

With `geometry_column`, each cached fragment is a region (the geometries of the rows that satisfy it, or their H3 cells), and p0 is restricted to the rows within `buffer_distance` of the intersection of these regions. The buffer must be at least the distance between p0 and any row of any fragment that is used.

- Explicit `buffer_distance`: used unchecked. The caller guarantees this bound for every fragment of the query (with the default `min_component_size`, fragments may contain any of its tables).
- `None` (default): derived by `compute_buffer_distance(query)`, the diameter of the query's distance graph. Only top-level conjuncts of the outer query (its `WHERE` and inner-join `ON`) with a constant distance link two tables: `ST_DWithin(a.geom, b.geom, d)`, `ST_DFullyWithin`, or an upper bound on a PostGIS distance call (`ST_Distance`, `ST_DistanceSphere`, `ST_DistanceSpheroid`, `ST_3DDistance`, `ST_MaxDistance`) in either direction (`ST_Distance(a.geom, b.geom) < d`, `d > ST_Distance(...)`, `... BETWEEN x AND d`). A distance under `NOT`, inside `OR`, in a subquery, or with a non-constant radius links nothing, and so does a bound on another expression of two tables (a squared distance such as `POWER(dx, 2) + POWER(dy, 2) < 90000`, `SQRT(...)` of coordinates, a user function): its value need not be the distance in the geometry column's unit. A query over a single table gets 0.
- The derived bound can be larger than necessary: several bounds on the same pair of tables count with the largest, not the smallest. Pass `buffer_distance` explicitly to use a tighter value.
- If some table is not linked to p0 (for example joined only on an attribute, `p1.name = p3.name`), only the fragments whose tables are all linked to p0 are used, with the diameter of those tables. If none of them is cached, if the H3 `mv` or `column` cell mode would restrict the other aliases of p0's table too, or if the query is not a single `SELECT` over tables (CTE, set operation, derived table), the query runs without the cache: the statistics contain `uncached_reason: "spatial_unbounded"` and a warning is logged.
- A query over several tables without any distance predicate raises `ValueError`; pass `buffer_distance`.
- Points only: the bound adds up distances between rows, which bounds the distance between points, not between extended geometries (two polygons each within 100 m of a third can be far apart at their far ends), and `rocksdict_h3_grouped` stores the cell of each geometry's centroid. With polygons or lines the spatial cache can lose rows.
- `rocksdict_h3_grouped` converts the buffer into H3 rings assuming metres; the query's distances must be in metres for it (a geometry column in degrees, e.g. SRID 4326 without a `::geography` cast, is not detected).

#### `apply_cache(query, cache_handler, partition_key, ..., geometry_column=None, buffer_distance=None)`

Applies partition cache to a query using regular (non-lazy) cache handlers. Supports spatial mode. Accepts the same `cost_estimator` / `min_query_cost` gate and `join_every_table` option as `apply_cache_lazy`. Like `apply_cache_lazy`, it takes `sql_dialect` (default `"postgres"`), the sqlglot dialect the enhanced query is parsed and rendered in (spatial mode: PostgreSQL only).

**Requirement (both `apply_cache` and `apply_cache_lazy`):** the partition key column must not be NULL in rows the query can return. Cached key sets never contain NULL, so every restriction (`IN`, a key table, the `FALSE` of an empty intersection) removes the rows of the restricted table whose key is NULL.

**Spatial Parameters** (in addition to standard parameters):
- `geometry_column` (str | None, optional): Enables spatial mode. Requires a spatial cache handler with `get_spatial_filter()` method. Sound for point geometries only.
- `buffer_distance` (float | None, optional): Buffer distance for the spatial filter, as for `apply_cache_lazy` (see [Spatial buffer](#spatial-buffer-buffer_distance)).

**Example:**
```python
# Non-lazy spatial cache application
enhanced_query, stats = partitioncache.apply_cache(
    query="SELECT * FROM poi AS p1 WHERE p1.type = 'restaurant'",
    cache_handler=spatial_cache_handler,
    partition_key="spatial_h3",
    geometry_column="geom",
    buffer_distance=500.0,
    min_component_size=1,
)
```

#### `extend_query_with_spatial_filter(query, spatial_filter_wkb, geometry_column, buffer_distance, srid=4326, p0_alias=None)`

Extends a SQL query with a pre-computed spatial filter geometry (WKB bytes). Non-lazy counterpart to `extend_query_with_spatial_filter_lazy()`.

**Parameters:**
- `query` (str): The original SQL query.
- `spatial_filter_wkb` (bytes): Pre-computed spatial filter geometry as WKB bytes.
- `geometry_column` (str): The geometry column name in the target table.
- `buffer_distance` (float): Buffer distance in meters.
- `srid` (int, optional): SRID of the spatial filter geometry (default: 4326).
- `p0_alias` (str | None, optional): Table alias to apply the filter to.

**Returns:**
- `str`: The extended SQL query with spatial filter.

#### `extend_query_with_spatial_filter_lazy(query, spatial_filter_sql, geometry_column, buffer_distance, srid=4326, p0_alias=None)`

Extends a SQL query with a spatial filter using a lazy SQL subquery that produces geometry.

**Parameters:**
- `query` (str): The original SQL query.
- `spatial_filter_sql` (str): SQL subquery returning a geometry to filter against.
- `geometry_column` (str): The geometry column name in the target table.
- `buffer_distance` (float): Buffer distance in meters (uses geography cast for SRID 4326; skipped for metric SRIDs).
- `srid` (int, optional): SRID of the spatial filter geometry (default: 4326).
- `p0_alias` (str | None, optional): Table alias to apply the filter to.

**Returns:**
- `str`: The extended SQL query with spatial filter.

Both spatial extension functions additionally accept `use_intersects`, `spatial_method`, `subdivide_max_vertices`, `auto_detect_partition_join`, and `partition_join_table`. All spatial extension functions (also the H3 ones below) take `sql_dialect` (default `"postgres"`), the dialect the query is parsed and rendered in; their output is PostgreSQL/PostGIS SQL.

#### `extend_query_with_h3_cell_filter_lazy(query, cell_sql, geometry_column, srid, resolution, p0_alias=None)`

Extends a query with an H3 cell membership filter from a SQL subquery producing cell IDs: creates an indexed temporary table from `cell_sql` and adds `h3_lat_lng_to_cell(<centroid>, resolution)::bigint IN (SELECT cell FROM <tmp>)`. Pure cell lookup — no geometry reconstruction.

**Returns:**
- `str`: Multi-statement script (same single-transaction rules as the other temp-table methods).

#### `extend_query_with_h3_cell_filter(query, cell_ids, geometry_column, srid, resolution, p0_alias=None)`

Non-lazy counterpart: builds the same filter from a pre-computed `set[int]` of H3 cell IDs (temporary table from a `VALUES` clause).

#### `extend_query_with_h3_cell_lookup(query, cell_ids, cell_mode="inline", h3_cell_table=None, h3_cell_column="h3_cell_id", h3_cell_id_column=None, p0_alias=None, geometry_column=None, srid=4326, resolution=9, filter_all_tables=True)`

Filters a query via H3 cell-ID lookup with three modes: `"inline"` (compute `h3_lat_lng_to_cell` on the fly from `geometry_column`), `"mv"` (join a materialized view named in `h3_cell_table`), or `"column"` (use a pre-computed cell-ID column named in `h3_cell_id_column`). With `filter_all_tables=True` (default), all aliases referencing the same base table are filtered, giving the planner accurate cardinality estimates for cross-join queries.

**Returns:**
- `str`: The extended SQL query.

### Queue Operations

#### `push_to_original_query_queue(query: str, partition_key: str = "partition_key", partition_datatype: str | None = None, queue_provider: str | None = None)`

Adds queries to the processing queue for background cache population.

**Parameters:**
- `query` (str): SQL query to process
- `partition_key` (str): Partition column name
- `partition_datatype` (str | None): Partition data type
- `queue_provider` (str | None): The queue provider to use.

**Returns:**
- `bool`: Success status

**Example:**
```python
# Add query for background processing
success = partitioncache.push_to_original_query_queue(
    query="SELECT DISTINCT city_id FROM restaurants WHERE rating > 4.0",
    partition_key="city_id",
    partition_datatype="integer"
)

if success:
    print("Query added to processing queue")
```

#### `push_to_query_variant_queue(query_hash_pairs: list[tuple[str, str]], partition_key: str = "partition_key", partition_datatype: str = "integer", queue_provider: str | None = None, cache_backend: str | None = None, size_priority: bool | None = None, queue_priority: str | None = None)`

Pushes pre-decomposed query variants — `(query, hash)` pairs as produced by `generate_all_query_hash_pairs()` — directly to the second-tier queue, bypassing decomposition. This is the preferred public name; `push_to_query_fragment_queue` is the historical name for the same callable and remains available.

**Parameters:**
- `query_hash_pairs` (list[tuple[str, str]]): The `(variant_query, hash)` pairs to push.
- `partition_key` (str): The partition key of the variants.
- `partition_datatype` (str): The datatype of the partition key.
- `queue_provider` (str | None): The queue provider; None uses `QUERY_QUEUE_PROVIDER`.
- `cache_backend` (str | None): The cache backend the processor should use for these variants; None uses the processor's configuration.
- `queue_priority` (str | None): Which variants of all queued queries the PostgreSQL queue pops first: `smallest_first` (a new variant gets `10 - tables` of its outer FROM), `largest_first` (`tables`) or `none` (1). Under every rule a push of a waiting variant adds 1. None reads `QUERY_QUEUE_PRIORITY`, then `QUERY_QUEUE_SIZE_PRIORITY`; the default is `smallest_first`. Use one setting for all clients of a queue. The Redis queue ignores it, with a warning. See [Queue Priority for Query Variants](queue_system.md#queue-priority-for-query-variants).
- `size_priority` (bool | None): Alias of `queue_priority`: True is `smallest_first`, False is `none`.

**Returns:**
- `bool`: True if all pairs were pushed successfully. False, with an error log, if the push failed, including a wrong or contradicting environment (`QUERY_QUEUE_PRIORITY` unknown, or naming another rule than `QUERY_QUEUE_SIZE_PRIORITY`).

**Raises:**
- `ValueError`: For an unknown `queue_priority`, or for `queue_priority` and `size_priority` naming different rules.

**Example:**
```python
from partitioncache.query_processor import generate_all_query_hash_pairs

pairs = generate_all_query_hash_pairs(query, partition_key="city_id")
partitioncache.push_to_query_variant_queue(pairs, partition_key="city_id", partition_datatype="integer")
```

#### `get_queue_lengths(queue_provider: str | None = None)`

Retrieves current queue status for monitoring.

**Parameters:**
- `queue_provider` (str | None): The queue provider to use.

**Returns:**
- `dict`: Dictionary with 'original_query_queue' and 'query_fragment_queue' queue lengths.

**Example:**
```python
lengths = partitioncache.get_queue_lengths()
original = lengths.get("original_query_queue", 0)
fragment = lengths.get("query_fragment_queue", 0)
print(f"Queues: {original} original, {fragment} fragments")

# Monitor processing progress
import time
for i in range(10):
    lengths = partitioncache.get_queue_lengths()
    orig = lengths.get("original_query_queue", 0)
    frag = lengths.get("query_fragment_queue", 0)
    print(f"Progress: {orig} + {frag} = {orig + frag} total")
    time.sleep(5)
```

## Cache Handler Classes

### AbstractCacheHandler

Base class for all cache backends implementing the core interface.

The examples in this section operate on a **raw handler instance** (e.g. `cache = partitioncache.get_cache_handler("postgresql_array", singleton=True)` or `helper.underlying_handler`), whose methods take an explicit `partition_key` argument. The `PartitionCacheHelper` (see below) binds the partition key instead.

#### Core Methods

##### `set_entry(key: str, partition_key_identifiers: set[int] | set[str] | set[float] | set[datetime], query_text: str, partition_key: str = "partition_key", force_update: bool = False) -> bool`

High-level method that atomically stores both cache data and query metadata.

This is the **preferred way** to populate the cache as it ensures both cache data and query metadata are stored consistently in a single operation.

**Parameters:**
- `key` (str): Cache key (usually query hash)
- `partition_key_identifiers` (Set): Set of partition key values to cache
- `query_text` (str): SQL query text to store with the cache entry
- `partition_key` (str): Partition identifier (default: "partition_key")
- `force_update` (bool): If True, always update cache data. If False, only update metadata if cache entry exists (default: False)

**Returns:**
- `bool`: Success status

**Example:**
```python
from partitioncache.query_processor import hash_query

# Generate hash for query
query = "SELECT * FROM restaurants WHERE rating > 4.0"
query_hash = hash_query(query)

# Store both cache data and query metadata atomically
success = cache.set_entry(
    key=query_hash,
    partition_key_identifiers={1, 5, 10, 15, 20},
    query_text=query,
    partition_key="city_id"
)

# Later retrieve with full context
cached_data = cache.get(query_hash, "city_id")
cached_query = cache.get_query(query_hash, "city_id")
```

##### `set_cache(key: str, partition_key_identifiers: set[int] | set[str] | set[float] | set[datetime], partition_key: str = "partition_key") -> bool`

Stores a set of partition keys in the cache (cache data only).

**Note:** For most use cases, prefer `set_entry()` which also stores query metadata.

**Parameters:**
- `key` (str): Cache key (usually query hash)
- `partition_key_identifiers` (Set): Set of partition key values
- `partition_key` (str): Partition identifier

**Returns:**
- `bool`: Success status

**Example:**
```python
# Store partition keys only (query metadata stored separately)
success = cache.set_cache(
    key="restaurants_rating_4plus",
    value={1, 5, 10, 15, 20}
)
```

##### `get(key: str, partition_key: str = "partition_key") -> set[int] | set[str] | set[float] | set[datetime] | None`

Retrieves cached partition keys.

**Parameters:**
- `key` (str): Cache key to retrieve
- `partition_key` (str): Partition identifier

**Returns:**
- `Set | None`: Cached partition keys or None if not found

**Example:**
```python
# Retrieve cached data
cached_cities = cache.get("restaurants_rating_4plus")
if cached_cities:
    print(f"Found {len(cached_cities)} cities in cache")
```

##### `exists(key: str, partition_key: str = "partition_key", check_query: bool = False) -> bool`

Checks if a cache entry exists. With `check_query=True`, query metadata is consulted first: a missing query record returns False; an `'ok'` status additionally checks the cache entry; an error status (`'timeout'`/`'failed'`/`'limit'`) returns True without a cache check.

**Returns:**
- `bool`: True if key exists

##### `delete(key: str, partition_key: str = "partition_key") -> bool`

Removes a cache entry.

**Returns:**
- `bool`: Success status

##### `get_all_keys(partition_key="partition_key")`

Lists all cache keys for a partition.

**Returns:**
- `List[str]`: All cache keys

##### `get_partition_keys()`

Lists all partition keys and their datatypes.

**Returns:**
- `List[Tuple[str, str]]`: [(partition_key, datatype), ...]

**Example:**
```python
# Multi-partition usage
partitions = cache.get_partition_keys()
for partition_key, datatype in partitions:
    keys = cache.get_all_keys(partition_key)
    print(f"Partition '{partition_key}' ({datatype}): {len(keys)} keys")
```

#### Advanced Methods

##### `get_intersected(keys: set[str], partition_key: str = "partition_key") -> tuple[set[int] | set[str] | set[float] | set[datetime] | None, int]`

Computes intersection of multiple cached sets.

**Parameters:**
- `keys` (Set[str]): Cache keys to intersect
- `partition_key` (str): Partition identifier

**Returns:**
- `Tuple[Set, int]`: (intersection_result, successful_lookups)

**Example:**
```python
# Find intersection of multiple query results
intersection, hits = cache.get_intersected(
    keys={"restaurants_italian", "restaurants_rating_4plus", "restaurants_downtown"}
)
print(f"Intersection: {intersection} (from {hits} cache hits)")
```

##### `get_intersected_lazy(keys: set[str], partition_key: str = "partition_key") -> tuple[str | None, int]`

**Advanced** - Returns lazy SQL subquery for intersection operations. Defined on `AbstractCacheHandler_Lazy` (lazy-capable backends such as the PostgreSQL family and `duckdb_bit`), not on the base class.

**Returns:**
- `Tuple[str | None, int]`: (sql_subquery, cache_hits)

**Example:**
```python
# Get lazy subquery for optimal database integration
lazy_subquery, hits = cache.get_intersected_lazy(
    keys={"restaurants_italian", "restaurants_rating_4plus"}
)

if lazy_subquery:
    optimized_query = f"""
        SELECT * FROM restaurants r 
        WHERE r.city_id IN ({lazy_subquery})
    """
```

The PostgreSQL handlers (`postgresql_array`, `postgresql_bit`, `postgresql_roaringbit`) read the cache entries when the query runs, not when the subquery is built. If entries are evicted in between, the subquery falls back to a placeholder that `extend_query_with_partition_keys_lazy` (and `apply_cache_lazy`) replace with all partition keys of the restricted table, so the query runs without the restriction instead of returning no rows. A subquery embedded by hand, as above, keeps the placeholder as `NULL` and returns no rows in that case.

### PartitionCacheHelper

High-level wrapper providing additional convenience methods and validation.

#### Properties

- `underlying_handler`: Access to the underlying cache handler
- `partition_key`: The partition key for this handler.
- `datatype`: The datatype for this handler.

#### Methods

The helper wraps a subset of the handler interface. All methods operate on the helper's bound partition key — they take **no** `partition_key` parameter. Failures are logged and return neutral values (False/None/empty) instead of raising.

- `set_entry(key, partition_key_identifiers, query_text, force_update=False)` - **Preferred** write path (cache data + query metadata)
- `set_cache(key, partition_key_identifiers)` - Store cache data only
- `get(key)` - Retrieve cached partition keys
- `exists(key, check_query=False)` - Check if entry exists
- `delete(key)` - Remove entry
- `set_null(key)` / `is_null(key)` - Negative-cache markers
- `set_query(key, querytext)` - Store query metadata only
- `get_query(key)` - Query text stored for a key (None if not stored)
- `get_intersected(keys)` - Intersect several cached sets
- `filter_existing_keys(keys, check_query=False)` - Subset of keys present in cache
- `get_all_keys()` - All keys of the bound partition
- `delete_partition()` - Drop the partition's data
- `close()` - Close the underlying handler

`LazyPartitionCacheHelper` (returned automatically by `create_cache_helper` for lazy-capable backends) additionally provides `get_intersected_lazy(keys)`.

Handler-level operations without a helper counterpart — e.g. `get_all_queries`, `register_partition_key`, `get_partition_keys` (list all partitions) — are reached via `underlying_handler`:

**Example:**
```python
# Create helper with default partition key
cache = partitioncache.create_cache_helper("postgresql_array", "user_id", "integer")

from partitioncache.query_processor import hash_query

# Store entry with query metadata (recommended)
query = "SELECT * FROM orders WHERE status = 'pending'"
query_hash = hash_query(query)
cache.set_entry(query_hash, {1, 5, 10}, query)

# Retrieve cache data and metadata
user_ids = cache.get(query_hash)
original_query = cache.get_query(query_hash)
all_queries = cache.underlying_handler.get_all_queries(cache.partition_key)
```

##### Working with additional partition keys

`register_partition_key(partition_key, datatype, **kwargs)` lives on the **handler**, not the helper. To work with several partition keys, create one helper per key (they share the same singleton handler), or use the handler directly:

```python
# One helper per partition key (recommended)
city_cache = partitioncache.create_cache_helper("postgresql_array", "city_id", "integer")
price_cache = partitioncache.create_cache_helper("postgresql_array", "price_range", "float")

price_cache.set_cache("expensive_items", {99.99, 199.99})

# Or register directly on the handler
cache.underlying_handler.register_partition_key("region_id", "integer")
```

## Query Processing Utilities

### `generate_all_query_hash_pairs(query: str, partition_key: str, min_component_size=1, follow_graph=True, keep_all_attributes=True, canonicalize_queries=False, ...)`

The exported lower-level API: generates all query variants and returns them as `list[tuple[str, str]]` of `(variant_query, hash)` pairs — the format consumed by `push_to_query_variant_queue()`. Accepts the full variant-generation parameter set (`auto_detect_partition_join`, `partition_join_table`, `max_component_size`, `bucket_steps`, `add_constraints`, `remove_constraints_all`, `remove_constraints_add`, `max_conditions_removed`, `protected_patterns`, and the spatial parameters `skip_partition_key_joins`/`geometry_column`).

The pairs come in arbitrary (set) order.

### `order_variants_for_population(query_hash_pairs: list[tuple[str, str]])`

Returns the pairs sorted smallest first: fewest tables in the outer `FROM`, then fewest `WHERE` conditions (stable; unparseable variants last). The relaxations of a variant join fewer tables or keep fewer conditions, so when variants are populated in this order, the cached keys of its relaxations exist when a variant runs and can restrict it. `pcache-monitor` and `pcache-add --queue` apply it before pushing to the variant queue.

```python
import partitioncache
from partitioncache import generate_all_query_hash_pairs, order_variants_for_population
from partitioncache.query_processor import generate_all_hashes

for variant, variant_hash in order_variants_for_population(generate_all_query_hash_pairs(query, "city_id")):
    lookup = set(generate_all_hashes(variant, "city_id")) - {variant_hash}
    keys, _hits = cache_handler.get_intersected(lookup, "city_id")
    if keys is not None and len(keys) <= max_keys:
        variant = partitioncache.extend_query_with_partition_keys(variant, keys, "city_id")
    ...  # execute variant and store its keys under variant_hash
```

### `to_population_form(query: str, partition_key: str, form="distinct", *, key_unique=False, sql_dialect="postgres")`

The text a query variant is executed in to populate the cache. `"distinct"` (the default) returns the variant unchanged. `"exists"` executes a variant that selects the key of its partition-join table (the generator's alias `p1`) as

```sql
SELECT DISTINCT p1.<key> FROM <partition-join table> AS p1 WHERE EXISTS (SELECT 1 FROM <other tables> WHERE <conditions>)
```

It returns the same keys: a row of the partition-join table is kept if some combination of the other tables meets the conditions, and PostgreSQL can stop at the first one (a nested loop semi join per key), where the `SELECT DISTINCT` form builds every combination before the duplicates are removed. Whether that is faster depends on the plan: with a hash or merge semi join there is no early stop, and a very selective variant can be slower than its `SELECT DISTINCT` form.

- `key_unique=True` also drops the outer `DISTINCT`, for a partition-join table that holds each key once. Nothing checks it: on a table that holds a key more than once the cached key sets stay right, but a handler that stores keys as an array (`postgresql_array` through lazy insertion) then stores the duplicates and counts them.
- Only the execution text changes. The hash, the cache lookup, the queued text and the stored query text stay those of the variant, so existing cache entries remain valid and both forms can populate the same cache.
- Returned unchanged: a dialect other than PostgreSQL; a variant without a partition-join table, or with no other table; a partition-key subquery condition (`<alias>.<key> IN (SELECT ...)` or `= ANY (SELECT ...)`), which stays a filter of the whole statement; geometry or grid-cell output; and anything but a single `SELECT DISTINCT <alias>.<key>` over a comma-separated list of tables (explicit joins, `GROUP BY`, `ORDER BY`, `LIMIT`, a `WITH` clause, a set operation, a script).
- Used by `populate_query_variants(population_form=...)`, `pcache-add --direct --population-form` and `pcache-monitor --population-form`. A restriction with the cache is looked up on the variant and applied to the partition-join table of the EXISTS form.

### `populate_query_variants(query_hash_pairs, partition_key, cache_handler, db_handler, restrict=True, max_restriction_keys=None, method="IN", sql_dialect="postgres", variant_settings=None, lazy=False, population_form="distinct", population_key_unique=False)`

Executes and caches the variants of one query sequentially, smallest first. Each variant is restricted with the cache the way a query is (`partitioncache.population.restrict_with_cache`): `get_partition_keys` (or `get_partition_keys_lazy` with `lazy=True`) generates the variant's sub-variants, hashes them and intersects the cached entries among them. A sub-variant joins a subset of the variant's tables and keeps a subset of its conditions (distance bounds possibly widened by `bucket_steps`), so its keys are a superset of the variant's keys; restricted to the intersection, the variant returns the same keys. Variants that use a table several times are restricted like any other.

- `variant_settings`: the keyword arguments of `generate_all_query_hash_pairs` the pairs were generated with. The lookup generates the sub-variants with the same settings; missing ones take the defaults of `generate_all_query_hash_pairs` (those of `get_partition_keys` differ). With other settings the lookup finds fewer relaxations, and with another `skip_partition_key_joins` it can hit entries that are not relaxations of the variant.
- For a key generated with `skip_partition_key_joins=True` the tables of a variant are not all joined on the key, so only the table whose key the variant selects is restricted.
- Variants already in the cache are not executed; their entries restrict the others through the lookup, as do entries of other queries.
- An empty eager intersection means the variant has no rows; it is stored as an empty set without executing it.
- `max_restriction_keys`: restrict only when the intersection has at most this many keys. With `lazy=True` the keys are counted with one extra query, which needs a PostgreSQL handler; other lazy handlers restrict without the limit.
- `join_every_table=True` (`TMP_TABLE_JOIN` and `UNLOGGED_TABLE_JOIN` only) joins the key table to every table of a variant; refused for keys without partition key joins. Without it, the JOIN methods join the key table to the variant's key table (p0).
- `isolate_key_table_join=True` (`TMP_TABLE_JOIN` and `UNLOGGED_TABLE_JOIN` only) writes the key table's side of the join as `COALESCE(k, k)`; see `extend_query_with_partition_keys`.
- `lazy=True` restricts with a subquery on the cache (`IN_SUBQUERY`, `TMP_TABLE_IN`, `TMP_TABLE_JOIN`, `UNLOGGED_TABLE_IN` or `UNLOGGED_TABLE_JOIN`); it needs an `AbstractCacheHandler_Lazy` whose tables the database can read, and no key limit.
- `population_form="exists"` executes each variant that joins a partition-join table in its EXISTS form (`to_population_form`), on PostgreSQL; `population_key_unique=True` drops its outer `DISTINCT`. The lookup, the hash and the stored query text stay those of the variant, and a restriction goes on the partition-join table. Default `"distinct"`: the variants run as they are.
- Spatial and grid variants (`geometry_column`, `grid_cell_size` in `variant_settings`) are populated unrestricted with a warning.
- Relaxations that failed, timed out or are still running have no entry and do not restrict.
- `db_handler.execute` must raise on errors. A failure returned as an empty result would be cached as "no rows" and empty every variant it restricts; `SQLiteDBHandler` logs errors and returns `[]`.

**Returns:** `PopulationStats` with `executed`, `restricted`, `empty_without_execution`, `already_cached`, `failed`, `store_failed`, and why variants were not restricted: `no_relaxation` (the smallest variants), `no_cached_relaxation`, `over_key_limit`, `no_key_alias`, `lookup_failed`. When restriction is on and variants had relaxations but none was restricted, a warning is logged.

```python
from partitioncache import generate_all_query_hash_pairs, populate_query_variants

settings = {"min_component_size": 1, "keep_all_attributes": True, "bucket_steps": 0, "partition_key_source_table": "flights"}
pairs = generate_all_query_hash_pairs(query, "flight_id", **settings)
stats = populate_query_variants(pairs, "flight_id", cache_handler, db_handler, variant_settings=settings, max_restriction_keys=flight_count // 4)
```

### `generate_all_hashes(query: str, partition_key: str, min_component_size=1, follow_graph=True, fix_attributes=True, canonicalize_queries=False)`

Generates query variants and their hashes for cache lookup. Thin wrapper around `generate_all_query_hash_pairs` returning only the hashes.

**Parameters:**
- `query` (str): SQL query to process
- `partition_key` (str): Partition column name
- `min_component_size` (int): The minimum number of tables in the partial queries.
- `follow_graph` (bool): If True, only connected partial queries are returned.
- `fix_attributes` (bool): If True, only partial queries with original attributes are returned.
- `canonicalize_queries` (bool): If True, the query is canonicalized before hashing.

**Returns:**
- `List[str]`: A list of hashes.

**Example:**
```python
from partitioncache.query_processor import generate_all_hashes

# Generate variants for cache lookup
hashes = generate_all_hashes(
    query="SELECT * FROM users WHERE age > 25 AND city = 'NYC'",
    partition_key="user_id"
)

for hash_value in hashes:
    print(f"Hash: {hash_value}")
```

## Error Handling

PartitionCache uses standard Python exceptions for error handling. Most operations return boolean values or None to indicate success/failure states.

### Common Error Patterns

```python
import partitioncache

try:
    # Cache operations
    cache = partitioncache.create_cache_helper("postgresql_array", "user_id", "integer")
    result = cache.get("query_hash")
    
    # Check operation success
    if not cache.set_cache("key1", {1, 2, 3}):
        print("Failed to store data in cache")
        
except ValueError as e:
    print(f"Configuration or validation error: {e}")
    # Handle datatype mismatches, invalid parameters
    
except Exception as e:
    print(f"Unexpected error: {e}")
    # Handle database connection issues, etc.
```

## Configuration and Environment

### Environment Variables

```python
import os

# Database configuration
os.environ['DB_HOST'] = 'localhost'
os.environ['DB_PORT'] = '5432'
os.environ['DB_USER'] = 'partitioncache_user'
os.environ['DB_PASSWORD'] = 'secure_password'
os.environ['DB_NAME'] = 'partitioncache_db'

# Cache backend
os.environ['CACHE_BACKEND'] = 'postgresql_array'
os.environ['PG_ARRAY_CACHE_TABLE_PREFIX'] = 'myapp_cache_'

# Queue provider
os.environ['QUERY_QUEUE_PROVIDER'] = 'postgresql'
os.environ['PG_QUEUE_TABLE_PREFIX'] = 'myapp_queue_'

# Redis configuration (if using Redis backends)
os.environ['REDIS_HOST'] = 'redis-server'
os.environ['REDIS_PORT'] = '6379'
os.environ['REDIS_PASSWORD'] = 'redis_password'
```

### Programmatic Configuration

`get_cache_handler(cache_type, singleton=False)` accepts no connection kwargs — all connection settings are read from environment variables. Set them programmatically before creating the handler if needed:

```python
import os
from partitioncache.cache_handler import get_cache_handler

os.environ["DB_HOST"] = "custom-db-server"
os.environ["DB_NAME"] = "custom_db"
os.environ["DB_USER"] = "custom_user"
os.environ["DB_PASSWORD"] = "custom_password"
os.environ["DB_PORT"] = "5432"
os.environ["PG_ARRAY_CACHE_TABLE_PREFIX"] = "custom_cache_"

cache_handler = get_cache_handler("postgresql_array", singleton=True)
```

## Advanced Usage Patterns

### Multi-Partition Applications

```python
from datetime import datetime

# One helper per partition key; they share the same singleton handler
city_cache = partitioncache.create_cache_helper("postgresql_array", "city_id", "integer")
region_cache = partitioncache.create_cache_helper("postgresql_array", "region_name", "text")
time_cache = partitioncache.create_cache_helper("postgresql_array", "time_bucket", "timestamp")

# Store data across partitions (recommended: use set_entry with query text)
from partitioncache.query_processor import hash_query

spatial_query = "SELECT * FROM locations WHERE city_id IN (1,5,10)"
city_cache.set_entry(hash_query(spatial_query), {1, 5, 10}, spatial_query)

temporal_query = "SELECT * FROM events WHERE time_bucket >= '2024-01-01'"
time_cache.set_entry(hash_query(temporal_query), {datetime(2024, 1, 1), datetime(2024, 2, 1)}, temporal_query)

regional_query = "SELECT * FROM regions WHERE region_name IN ('north','south')"
region_cache.set_entry(hash_query(regional_query), {"north", "south"}, regional_query)

# Enumerate partitions via the underlying handler
handler = city_cache.underlying_handler
for partition_key, datatype in handler.get_partition_keys():
    keys = handler.get_all_keys(partition_key)
    print(f"Partition {partition_key} ({datatype}): {len(keys)} cached queries")
```

### Hierarchical Caching

```python
def implement_hierarchical_cache():
    """Implement fallback cache hierarchy."""
    
    # Create cache hierarchy
    primary_cache = partitioncache.create_cache_helper("postgresql_array", "city_id", "integer")
    fallback_cache = partitioncache.create_cache_helper("postgresql_array", "region_id", "integer")
    
    def get_with_fallback(query_hash):
        # Try primary cache first (each helper is bound to its partition key)
        result = primary_cache.get(query_hash)
        if result:
            return result, "city_level"
            
        # Fallback to region level
        result = fallback_cache.get(query_hash)
        if result:
            return result, "region_level"
            
        return None, "cache_miss"
    
    return get_with_fallback
```

### Performance Monitoring

```python
import time
from functools import wraps

def monitor_cache_performance(func):
    """Decorator for monitoring cache operations."""
    @wraps(func)
    def wrapper(*args, **kwargs):
        start_time = time.time()
        try:
            result = func(*args, **kwargs)
            duration = time.time() - start_time
            print(f"Cache operation {func.__name__} completed in {duration:.3f}s")
            return result
        except Exception as e:
            duration = time.time() - start_time
            print(f"Cache operation {func.__name__} failed after {duration:.3f}s: {e}")
            raise
    return wrapper

# Apply monitoring to cache operations
@monitor_cache_performance
def cached_query_lookup(query, cache, partition_key):
    return partitioncache.get_partition_keys(query, cache.underlying_handler, partition_key)
```

### Batch Operations

```python
def batch_cache_population(queries_and_results, cache):
    """Efficiently populate cache with multiple queries."""
    
    success_count = 0
    for query, partition_keys in queries_and_results:
        # Generate hash for query
        from partitioncache.query_processor import hash_query
        query_hash = hash_query(query)
        
        # Store in cache (helper is bound to its partition key)
        if cache.set_cache(query_hash, partition_keys):
            success_count += 1
    
    print(f"Batch population: {success_count}/{len(queries_and_results)} successful")
    return success_count
```

## Best Practices

### 1. Error Handling

```python
def robust_cache_operation(cache, operation, *args, **kwargs):
    """Robust cache operation with fallback."""
    try:
        result = getattr(cache, operation)(*args, **kwargs)
        if result is False:  # Operation failed
            print(f"Cache operation {operation} failed silently")
            return None
        return result
    except Exception as e:
        print(f"Cache operation {operation} raised exception: {e}")
        return None

# Usage
cached_data = robust_cache_operation(cache, 'get', 'query_hash')
```

### 2. Connection Management

```python
import atexit

def setup_cache_with_cleanup():
    """Setup cache with proper cleanup."""
    cache = partitioncache.create_cache_helper("postgresql_array", "user_id", "integer")
    
    # Register cleanup function
    atexit.register(lambda: cache.underlying_handler.close())
    
    return cache
```

### 3. Performance Optimization

```python
# Use apply_cache_lazy for optimal performance
def optimized_query_execution(query, cache, partition_key):
    """Execute query with optimal cache integration."""
    
    # Use lazy cache application
    enhanced_query, stats = partitioncache.apply_cache_lazy(
        query=query,
        cache_handler=cache.underlying_handler,
        partition_key=partition_key,
        method="TMP_TABLE_IN"  # Best for complex queries
    )
    
    if stats['enhanced']:
        print(f"Query optimized: {stats['cache_hits']}/{stats['generated_variants']} cache hits")
        # Execute enhanced_query which contains optimized SQL
        return enhanced_query
    else:
        print("No cache optimization available")
        return query
```

This API reference provides comprehensive coverage of all PartitionCache functionality with practical examples for effective usage in applications.
