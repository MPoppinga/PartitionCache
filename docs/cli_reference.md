# PartitionCache CLI Reference Guide

This comprehensive reference covers all CLI tools and their complete parameter sets.

## Overview

PartitionCache provides six main CLI tools:

| Tool | Purpose | Key Features |
|------|---------|--------------|
| `pcache-manage` | Central management tool | Setup, status, cache operations, maintenance |
| `pcache-add` | Add queries to cache | Direct execution or queue-based processing |
| `pcache-read` | Read cached partition keys | Query cache with flexible output formats |
| `pcache-monitor` | Monitor and process queues | Multi-threaded queue processing with optimization |
| `pcache-postgresql-queue-processor` | PostgreSQL-native queue processor | pg_cron integration, database-native processing |
| `pcache-postgresql-eviction-manager` | PostgreSQL cache eviction | Automatic cache cleanup and management |

---

## pcache-manage

**Central management tool for PartitionCache operations**

### Basic Usage
```bash
pcache-manage [--env ENV_FILE] {setup,status,cache,queue,maintenance} ...
```

### Global Options
- `--env ENV_FILE` - Environment file path (default: `.env`)
  - Loads database credentials and configuration
  - Supports custom environment files for different deployments

### Exit Status
- `cache copy`, `cache export`, `cache import`, `maintenance prune` and `queue clear` exit 1 when any entry, query or partition could not be processed (after processing the others); the logged counts include only entries that were stored. `copy` and `export` with a `--partition-key` that does not exist exit 1

### Subcommands

#### setup - Setup PartitionCache Infrastructure
```bash
pcache-manage setup {all,queue,cache} [OPTIONS]
```

**Subcommands:**
- `all` - Set up all tables (recommended for new projects)
  - Creates cache metadata tables
  - Creates queue tables
  - Sets up proper indexes and constraints
  - **Options:**
    - `--cache BACKEND` - Cache backend to setup (defaults to CACHE_BACKEND env var)
    - `--queue PROVIDER` - Queue provider to setup (defaults to QUERY_QUEUE_PROVIDER env var)
- `queue` - Set up queue tables only
  - Creates `original_query_queue` and `query_fragment_queue`
  - Sets up queue-related indexes
  - **Options:**
    - `--queue PROVIDER` - Queue provider to setup (defaults to QUERY_QUEUE_PROVIDER env var)
- `cache` - Set up cache metadata tables only
  - Creates partition metadata tables
  - **Options:**
    - `--cache BACKEND` - Cache backend to setup (defaults to CACHE_BACKEND env var)
- `grid` - Set up grid-cell spatial keys for a fact table (see `docs/spatial_grid_keys.md`)
  - Installs `partitioncache_grid_cell(geometry, float8)`, checks that the table's extent fits the cell packing, and
    optionally creates the expression indexes the rewritten queries use (connection from `DB_*`)
  - **Options:**
    - `--table TABLE` (required), `--geometry-column COL` (default `geom`)
    - `--cell-size SIZE` (required, repeatable) - one grid key per size, in the SRID's units
    - `--max-distance D` (required) - largest `ST_DWithin` diameter of the queries (packing margin)
    - `--create-indexes`, `--index-prefix-column COL` - create `(cell)` and `(COL, cell)` indexes per size

**Examples:**
```bash
# Setup with environment defaults
pcache-manage setup all

# Setup specific backends
pcache-manage setup all --cache redis_set --queue postgresql
pcache-manage setup cache --cache postgresql_array
pcache-manage setup queue --queue redis
```
  - Sets up cache-related indexes

#### status - Check System Status
```bash
pcache-manage status [{all,env,tables}]
```

**Subcommands:**
- *(default/no subcommand)* - Show comprehensive status overview
  - Automatically detects all configured backends and queue providers
  - Displays status for each backend with valid environment configuration
  - Shows queue statistics for all configured providers
  - Shows system health checks and recommendations
  - Same as `status all`
- `all` - Show comprehensive status overview (explicit)
  - Configuration details:
    - Default cache backend and queue provider from environment
    - List of all detected configured backends and providers
  - Queue statistics for each configured provider:
    - Original and fragment queue counts
    - pg_cron processor status for PostgreSQL
  - Cache statistics for each configured backend:
    - Total entries, valid entries, limit/timeout entries
    - Partition count and top partitions by size
  - System health checks (eviction manager status)
- `env` - Validate environment configuration only
  - Checks all required environment variables
  - Tests database connectivity
  - Validates cache backend configuration
- `tables` - Check table status and accessibility only
  - Verifies table existence
  - Checks table permissions
  - Reports table statistics

**Example Output:**
```
📋 Configuration:
  Default Cache Backend: postgresql_array
  Default Queue Provider: postgresql
  Configured Cache Backends: postgresql_array, redis_set, rocksdb_bit
  Configured Queue Providers: postgresql, redis

📊 Queue Status:
  Provider: postgresql
    Original Query Queue: 150 entries
    Query Fragment Queue: 1,230 entries
    ✓ PostgreSQL Queue Processor (pg_cron) is enabled
  
  Provider: redis
    Original Query Queue: 0 entries
    Query Fragment Queue: 0 entries

💾 Cache Status:
  Backend: postgresql_array
    Total Cache Entries: 45,230
    Valid Entries: 44,100
    Partitions: 5
    
  Backend: redis_set
    Total Cache Entries: 12,450
    Valid Entries: 12,000
    Partitions: 3
```

#### cache - Cache Operations
```bash
pcache-manage cache {count,overview,copy,export,import,delete} [options]
```

**Subcommands:**

**`count` - Count cache entries**
```bash
pcache-manage cache count [--type CACHE_TYPE] [--all]
```
- `--type CACHE_TYPE` - Specific cache type (default: from `CACHE_BACKEND` env var)
- `--all` - Count all cache types simultaneously

**`overview` - Show detailed partition overview**
```bash
pcache-manage cache overview
```
- Displays partition keys, datatypes, and entry counts
- Shows cache utilization statistics

**`copy` - Copy cache between backends**
```bash
pcache-manage cache copy --from SOURCE_TYPE --to TARGET_TYPE
```
- Supports copying between any compatible cache backends
- Preserves partition key mappings and datatypes

**`export` - Export cache to file**
```bash
pcache-manage cache export [--type CACHE_TYPE] --file ARCHIVE_FILE
```
- `--type CACHE_TYPE` - Cache type to export (default: from env)
- `--file ARCHIVE_FILE` - Output archive file path (pickle format)

**`import` - Import cache from file**
```bash
pcache-manage cache import [--type CACHE_TYPE] --file ARCHIVE_FILE
```
- `--type CACHE_TYPE` - Target cache type (default: from env)
- `--file ARCHIVE_FILE` - Input archive file path

**`delete` - Delete cache**
```bash
pcache-manage cache delete [--type CACHE_TYPE] [--partition PARTITION_KEY]
```
- `--type CACHE_TYPE` - Cache type to delete from
- `--partition PARTITION_KEY` - Delete specific partition only

#### queue - Queue Operations
```bash
pcache-manage queue {count,clear}
```

**Subcommands:**
- `count` - Count queue entries
  - Shows original and fragment queue depths
  - Displays processing statistics
- `clear` - Clear queue entries
  - Removes all pending queue items
  - Useful for resetting during development

#### maintenance - Maintenance Operations
```bash
pcache-manage maintenance {prune,evict,cleanup,partition} [options]
```

**Subcommands:**

**`prune` - Remove old queries**
```bash
pcache-manage maintenance prune [--days DAYS] [--type CACHE_TYPE]
```
- `--days DAYS` - Remove queries older than specified days
- `--type CACHE_TYPE` - Specific cache type to prune (default: all)

**`evict` - Evict cache entries based on strategy**
```bash
pcache-manage maintenance evict [--strategy STRATEGY] [--type CACHE_TYPE]
```
- Uses configurable eviction strategies (LRU, size-based, etc.)

**`cleanup` - Clean up cache entries**
```bash
pcache-manage maintenance cleanup [--remove-termination] [--remove-large SIZE]
```
- `--remove-termination` - Remove terminated/failed entries
- `--remove-large SIZE` - Remove entries larger than specified size

**`partition` - Partition management**
```bash
pcache-manage maintenance partition --delete PARTITION_KEY
```
- `--delete PARTITION_KEY` - Delete entire partition and all its data

---

## pcache-add

**Add queries to cache via direct execution or queue processing**

### Usage
```bash
pcache-add [options] --partition-key PARTITION_KEY {--direct|--queue|--queue-original}
```

### Query Input Options (Mutually Exclusive)
- `--query QUERY` - SQL query string to cache
- `--query-file QUERY_FILE` - Path to file containing SQL query

### Query Processing Options
- `--no-recompose` - Add query as-is without decomposition
  - **Default behavior**: Decomposes queries into subquery fragments
  - **With flag**: Adds the complete query directly to cache/queue
  - **Use case**: When you want to cache the exact query without optimization

### Variant Generation Configuration
Advanced options for controlling how query variants are generated for better cache coverage:

#### Distance Normalization
- `--bucket-steps STEPS` - Step size for normalizing distance conditions (number, JSON dict or JSON list)
  - **Default**: `1.0` (or `PARTITION_CACHE_BUCKET_STEPS` environment variable)
  - **Purpose**: Controls bucketing of distance ranges for better cache hits
  - **Example**: With `--bucket-steps 0.5`, distance `BETWEEN 1.6 AND 3.6` becomes `BETWEEN 1.5 AND 4.0`
  - The radius of `ST_DWithin`/`ST_DFullyWithin` is rounded up the same way: with `--bucket-steps 50`, `ST_DWithin(a.geom, b.geom, 120)` becomes `ST_DWithin(a.geom, b.geom, 150)`
  - **Per attribute**: a JSON dict `{pattern: step}` buckets every numeric comparison whose expression contains the pattern, also plain columns and negative bounds: `--bucket-steps '{"alt_max": 500, "vrate": 1}'` turns `alt_max <= 650` into `alt_max <= 1000` and `vrate <= -1.5` into `vrate <= -1`
  - **Levels**: a JSON list adds one bucketed variant set per entry, e.g. `--bucket-steps '[{"alt_max": 500}, {"alt_max": 2000}]'`
  - Lookups must use the same `bucket_steps`, or the bucketed variants are never hit
  - Choose the step in the unit of the distances: with geometries in degrees (SRID 4326) the default `1.0` turns `ST_DWithin(a.geom, b.geom, 0.001)` into a radius of 1, a variant that is expensive to fill and hardly filters

#### Partition Key Joins
- `--skip-partition-key-joins KEYS` - Comma-separated partition keys whose variants get no equality on the partition key between tables
  - **Default**: none (or `PARTITION_CACHE_SKIP_PARTITION_KEY_JOINS`); geometry keys always skip it
  - **Purpose**: Time-bucket keys used with temporal dilation; lookups skip these joins for them, so population must too or the hashes differ (see the API reference, "Temporal dilation")

#### Constraint Modification
- `--add-constraints JSON` - Add constraints to specific tables
  - **Format**: JSON object mapping table names to constraint conditions
  - **Example**: `'{"points": "size = 4", "regions": "active = true"}'`
  - **Purpose**: Create additional query variants with extra constraints
  - **Environment**: `PARTITION_CACHE_ADD_CONSTRAINTS`

- `--remove-constraints-all JSON` - Remove attributes from all query variants
  - **Format**: JSON array of attribute names to remove
  - **Example**: `'["color", "category"]'`
  - **Purpose**: Generalize queries by removing specific filters
  - **Environment**: `PARTITION_CACHE_REMOVE_CONSTRAINTS_ALL`

- `--remove-constraints-add JSON` - Remove attributes creating additional variants
  - **Format**: JSON array of attribute names to remove
  - **Example**: `'["size", "priority"]'`
  - **Purpose**: Generate variants both with and without specific constraints
  - **Environment**: `PARTITION_CACHE_REMOVE_CONSTRAINTS_ADD`

**Processing Order**: Constraint modifications are applied in the order: `remove-constraints-all` → `remove-constraints-add` → `add-constraints`, enabling replacement scenarios.

### Partition Configuration (Required)
- `--partition-key PARTITION_KEY` - Name of the partition key column (**Required**)
- `--partition-datatype {integer,float,text,timestamp,geometry}` - Partition key datatype
  - **Default**: Inferred from query analysis
  - **When to specify**: For explicit type validation or when inference fails
  - **Spatial**: Use `geometry` for spatial queries (requires `--cache-backend postgis_bbox` or `rocksdict_h3_grouped`)

### Spatial Configuration
- `--geometry-column GEOMETRY_COLUMN` - Name of the geometry column for spatial queries
  - **Default**: From `PARTITION_CACHE_GEOMETRY_COLUMN` environment variable, or `geom`
  - **Required when**: `--partition-datatype geometry` is used
  - **Note**: Buffer distance is not needed for cache population (only for cache application)

### Grid-Cell Spatial Keys
- `--grid-cell-size KEY=SIZE[,KEY=SIZE]` - Partition keys that hold grid cells of `--geometry-column` (default `geom`), with
  their cell size
  - **Default**: none (or `PARTITION_CACHE_GRID_CELL_SIZES`)
  - **Requires**: `--partition-datatype integer` and a sparse-set backend (array, roaringbit, set handlers; not `*_bit`)
  - **Effect**: Fragments select the distinct cells of their geometry columns. The variant flags the grid lookup uses are
    forced (no partition-key joins, no join auto-detection). `--no-recompose` is rejected.
  - Lookups go through `apply_cache(..., geometry_column=..., grid_cell_size=...)`; see `docs/spatial_grid_keys.md`

### Execution Mode (Mutually Exclusive - Required)

#### Direct Execution
```bash
--direct
```
- Executes query immediately and stores results in cache
- **Best for**: Development, testing, small queries
- **Warning**: Can be slow for complex queries with many fragments
- Exits 1 if any variant could not be stored (after trying the others); a query without variants is logged as a warning
- `--restrict-variants`: executes the variants smallest first and restricts each to the cached keys of its relaxations, found by the cache lookup of a query with the same variant generation flags. An empty intersection is stored as an empty result without executing the variant. Spatial and grid keys are populated unrestricted. See `populate_query_variants` in the [API reference](api_reference.md).
- `--max-restriction-keys N`: only restrict when the intersection has at most N keys (implies `--restrict-variants`); a restriction to most of the keys filters little and costs a long key list
- `--restriction-method {IN,VALUES,TMP_TABLE_IN,TMP_TABLE_JOIN,UNLOGGED_TABLE_JOIN,UNLOGGED_TABLE_IN}`: how the keys restrict a variant (default: `IN`; `UNLOGGED_TABLE_*` needs `--db-backend postgresql`)
- `--fold-key-subqueries [integer|any_key_type]`: with a `TMP_TABLE_*` or `UNLOGGED_TABLE_*` restriction method, fold each variant's partition key subqueries into its key table (default: off)
- `--planner-collapse-limit N`: with a `TMP_TABLE_*` or `UNLOGGED_TABLE_*` restriction method, begin each restricted variant with `SET LOCAL join_collapse_limit = N` and `from_collapse_limit = N`
- `--join-every-table`: with `--restriction-method TMP_TABLE_JOIN` or `UNLOGGED_TABLE_JOIN`, join the key table to every table of a variant instead of its key table; only for keys whose tables are all joined on the partition key
- `--isolate-key-table-join`: with `--restriction-method TMP_TABLE_JOIN` or `UNLOGGED_TABLE_JOIN`, write the key table's side of the join as `COALESCE(k, k)`, so that PostgreSQL joins the key table to the restricted table and estimates it from that table (default: off). For a restricted table that is unique on the key and larger than the key table; see [The JOIN methods and the equivalence class](api_reference.md#the-join-methods-and-the-equivalence-class)
- `--population-form {distinct,exists}`: with `--direct`, the text each variant is executed in. `exists` runs a variant that joins a partition-join table as `SELECT DISTINCT p1.<key> FROM <partition-join table> AS p1 WHERE EXISTS (...)` on PostgreSQL; the hash and the stored query text stay the variant's (default: `distinct`, or `PARTITION_CACHE_POPULATION_FORM`). Queued variants run in the form of the `pcache-monitor` that executes them; the PostgreSQL queue processor (`pcache-postgresql-queue-processor`) runs them as they are. See `to_population_form` in the [API reference](api_reference.md)
- `--population-key-unique`: with `--population-form exists`, drop the outer `DISTINCT` for a partition-join table that holds each key once. Nothing checks it: on a table that holds a key more than once the cached key sets stay right, but `postgresql_array` (lazy insertion) stores the duplicates and counts them

#### Queue Processing
```bash
--queue
```
- Adds query fragments to `query_fragment_queue` for async processing
- **Best for**: Production workloads, complex queries
- **Processing**: Requires queue processor to be running
- **Duplicate Handling**: Uses non-blocking upsert with priority increment

#### Original Queue Processing
```bash
--queue-original
```
- Adds complete query to `original_query_queue`
- **Best for**: When you want the queue processor to handle decomposition
- **Processing**: Queue processor will fragment and process automatically
- **Duplicate Handling**: Uses non-blocking upsert with priority increment

#### Queue Operations (PostgreSQL)
All queue operations now use non-blocking upsert functions:
- **Batch Processing**: Fragment queues use efficient batch operations
- **Priority Management**: Duplicate entries increment priority counter
- **Concurrency Safe**: No blocking on concurrent insertions
- **Performance**: Optimal throughput with proper concurrency handling

### Backend Configuration
- `--queue-provider QUERY_QUEUE_PROVIDER` - Queue provider (`postgresql`, `redis`)
  - **Default**: `postgresql`
- `--queue-priority {smallest_first,largest_first,none}` (`pcache-add`, `pcache-monitor`) - Which query variants of
  all queued queries the PostgreSQL variant queue pops first: the smallest, the largest (most specific), or in push
  order (see [Queue System](queue_system.md#queue-priority-for-query-variants)). Use one setting for all clients of a
  queue. The Redis provider ignores it, with a warning.
  - **Default**: `QUERY_QUEUE_PRIORITY`, then `QUERY_QUEUE_SIZE_PRIORITY`, else `smallest_first`
- `--size-priority` / `--no-size-priority` (`pcache-add`, `pcache-monitor`) - Alias of `--queue-priority smallest_first`
  / `--queue-priority none`; given with a `--queue-priority` that names another rule, the command refuses to start
- `--cache-backend CACHE_BACKEND` - Cache backend type
  - **Default**: `postgresql_bit`
  - **Options**: `postgresql_array`, `postgresql_bit`, `redis_set`, `redis_bit`, etc.
- `--db-backend DB_BACKEND` - Database backend
  - **Default**: `postgresql`
  - **Options**: `postgresql`, `mysql`, `sqlite`

### Database Configuration
- `--db-name DB_NAME` - Target database name
  - **Default**: Read from environment (`DB_NAME`)
  - **Required**: Must be specified via parameter or environment
- `--env ENV` - Environment file path
  - **Default**: `.env`
  - **Purpose**: Loads database credentials and configuration

### Examples

**Direct cache population:**
```bash
pcache-add --direct \
  --query "SELECT DISTINCT city_id FROM restaurants WHERE rating > 4.0" \
  --partition-key "city_id" \
  --partition-datatype "integer" \
  --cache-backend "postgresql_array"
```

**Queue-based processing:**
```bash
pcache-add --queue-original \
  --query-file "complex_analytics_query.sql" \
  --partition-key "region_id" \
  --partition-datatype "text"
```

**No decomposition (exact query caching):**
```bash
pcache-add --queue --no-recompose \
  --query "SELECT * FROM users WHERE city_id IN (1,2,3)" \
  --partition-key "city_id"
```

**Advanced variant generation:**
```bash
pcache-add --direct \
  --query "SELECT * FROM points WHERE distance BETWEEN 1.6 AND 3.6 AND size = 4" \
  --partition-key "region_id" \
  --bucket-steps 0.5 \
  --add-constraints '{"points": "active = true"}' \
  --remove-constraints-add '["size"]'
```
This generates multiple variants:
- Original query with normalized distance (`BETWEEN 1.5 AND 4.0`)
- Variants with and without `size = 4` constraint
- Variants with added `active = true` constraint

**Spatial query (PostGIS BBox backend):**
```bash
pcache-add --queue \
  --query-file "spatial_query.sql" \
  --partition-key "spatial" \
  --partition-datatype geometry \
  --geometry-column geom \
  --cache-backend postgis_bbox
```

**Spatial query (direct execution):**
```bash
pcache-add --direct \
  --query "SELECT p.geom FROM points p JOIN regions r ON ST_DWithin(p.geom::geography, r.geom::geography, 1000)" \
  --partition-key "spatial" \
  --partition-datatype geometry \
  --geometry-column geom \
  --cache-backend postgis_bbox
```

---

## pcache-read

**Read partition keys from cache for a given query**

### Usage
```bash
pcache-read --query QUERY [options]
```

### Required Parameters
- `--query QUERY` - SQL query to look up in cache (**Required**)

**Note:** `pcache-read` returns the plain intersection of cached sets. For grid-cell keys that intersection is not a
sound restriction (the sets must be widened first), so read them through `apply_cache` instead.

### Cache Configuration
- `--cache-backend CACHE_BACKEND` - Cache backend to query
  - **Default**: From `CACHE_BACKEND` environment variable
- `--partition-key PARTITION_KEY` - Partition key column name
  - **Default**: From cache metadata or `partition_key`
- `--partition-datatype {integer,float,text,timestamp,geometry}` - Partition key datatype
  - **Default**: `integer`
  - **Spatial**: Use `geometry` for spatial queries with PostGIS backends

### Output Options
- `--output-format {list,json,lines}` - Output format for partition keys
  - **`list`**: Comma-separated values (e.g., `1,2,3,4,5`)
  - **`json`**: JSON array format (e.g., `[1,2,3,4,5]`)
  - **`lines`**: One partition key per line
- `--output-file OUTPUT_FILE` - Write output to file instead of console
  - **Default**: Print to stdout

### Configuration
- `--env-file ENV_FILE` - Environment file with cache configuration
  - **Default**: Uses environment variables

### Examples

**Basic cache lookup:**
```bash
pcache-read \
  --query "SELECT * FROM restaurants WHERE rating > 4.0" \
  --partition-key "city_id" \
  --partition-datatype "integer"
```

**JSON output to file:**
```bash
pcache-read \
  --query "SELECT * FROM events WHERE event_type = 'click'" \
  --partition-key "user_id" \
  --output-format json \
  --output-file "cached_users.json"
```

**Using custom cache backend:**
```bash
pcache-read \
  --query "SELECT * FROM products WHERE category = 'electronics'" \
  --cache-backend "redis_set" \
  --partition-key "store_id" \
  --partition-datatype "text" \
  --output-format lines
```

---

## pcache-monitor

**Monitor and process cache queues with multi-threaded execution**

### Usage
```bash
pcache-monitor [options]
```

### Backend Configuration
- `--db-backend {postgresql,mysql,sqlite,duckdb}` - Database backend type
  - **Default**: `postgresql`
- `--cache-backend CACHE_BACKEND` - Cache backend type
  - **Default**: From environment
- `--db-name DB_NAME` - Database name to use
  - **Default**: From environment (`DB_NAME`)
- `--db-dir DB_DIR` - Database directory (for SQLite)

### Processing Configuration
- `--max-processes MAX_PROCESSES` - Maximum number of worker processes
  - **Default**: CPU count
  - **Use case**: Control resource usage and concurrency
- `--max-pending-jobs MAX_PENDING_JOBS` - Maximum number of jobs to keep in pending buffer
  - **Default**: 2 * max_processes
  - **Purpose**: Limit memory usage by controlling how many queue items are consumed into memory
  - **Behavior**: When buffer is full, items remain in persistent queue until processing capacity becomes available
  - **Recommended**: 1-4x max_processes for optimal performance
- `--long-running-query-timeout LONG_RUNNING_QUERY_TIMEOUT` - Query timeout in seconds
  - **Default**: 300 seconds
  - **Purpose**: Prevent hanging queries from blocking processing

### Output Control
- `--limit LIMIT` - Limit number of returned partition keys per query
  - **Purpose**: Control memory usage for large result sets
  - A result with at least LIMIT partition keys is not stored; the variant gets the status `limit` and is not run again (unless `--force-recalculate`)
  - With `--limit`, lazy insertion is not used, because it stores results without counting them (spatial datatypes, which need lazy insertion, are populated without the limit)
- `--status-log-interval STATUS_LOG_INTERVAL` - Status logging interval when idle
  - **Default**: 10 seconds
  - **Purpose**: Reduce log noise during quiet periods

### Performance Optimization
- `--disable-optimized-polling` - Disable optimized polling and use simple polling
  - **Default**: Optimized polling enabled
  - **Optimized**: Uses LISTEN/NOTIFY for PostgreSQL, native blocking for Redis
  - **Simple**: Uses regular polling with sleep intervals
  - **Use case**: Troubleshooting or compatibility issues

### Cache Optimization Options

Cache-aware optimization leverages existing cache entries to restrict the search space of new queries before execution. When enabled, the monitor analyzes incoming fragment queries to identify potential cache matches, checks existing cache entries for overlapping conditions, applies restrictions to queries using cached partition keys, and preserves original queries in the cache while executing optimized versions. This approach significantly reduces database load by constraining queries to known partition key sets.

- `--enable-cache-optimization` / `--disable-cache-optimization` - Enable or disable cache-aware optimization for fragment queries
  - **Default**: Enabled
  - **Purpose**: Check existing cache entries to restrict search space before execution
  - **Benefit**: Reduces database load by applying IN/subquery restrictions
  - **Algorithm**: Generates subquery variants, checks cache for existing entries, applies restrictions if cache hits meet threshold
  - **Lookup settings**: the sub-variants of a fragment are generated with the monitor's variant generation flags (`--min-component-size`, `--bucket-steps`, `--skip-partition-key-joins`, the constraint flags, ...), the settings its decomposition uses; the monitor logs them at start. Fragments another client pushed (e.g. `pcache-add --queue`) are looked up with them too, so start the monitor with the client's flags: otherwise it finds fewer cached relaxations. For a key in `--skip-partition-key-joins` only the table whose key a fragment selects is restricted. Geometry and grid keys run unrestricted.
  - **Counts**: with the status log and at exit the monitor logs how many fragments were restricted and why the others were not; it warns at exit when fragments had relaxations but none was restricted.
  - **Variant order**: `pcache-monitor` and `pcache-add --queue` push the variants of a query smallest first (fewest tables, then fewest conditions), so the relaxations of a variant are usually cached before it runs. With several `--max-processes` workers a variant can still start before all of its relaxations finish.
- `--force-recalculate` - Force recalculation of cache entries even if they already exist
  - **Default**: Disabled
  - **Purpose**: Refresh existing cache entries with updated data from the source database
  - **Use case**: When underlying data has changed and cache needs to be updated
  - **Behavior**: Skips cache existence check and always executes queries to populate cache
  - **Performance**: Increases execution time but ensures cache freshness
- `--cache-optimization-method {IN,VALUES,IN_SUBQUERY,TMP_TABLE_IN,TMP_TABLE_JOIN,UNLOGGED_TABLE_JOIN,UNLOGGED_TABLE_IN}` - Method for applying cache restrictions
  - **`UNLOGGED_TABLE_JOIN` / `UNLOGGED_TABLE_IN`**: as the `TMP_TABLE_*` methods with an unlogged key table that parallel workers can read; the script drops it. Needs `--db-backend postgresql`
- `--fold-key-subqueries [integer|any_key_type]` - With a `TMP_TABLE_*` or `UNLOGGED_TABLE_*` method: fold a fragment's partition key subqueries (`key IN (subquery)`) into its key table, see [fold_key_subqueries.md](fold_key_subqueries.md). Without a value: integer and decimal keys; `any_key_type` also text and timestamp keys. Default: off
- `--planner-collapse-limit N` - With a `TMP_TABLE_*` or `UNLOGGED_TABLE_*` method: begin each restricted fragment with `SET LOCAL join_collapse_limit = N` and `SET LOCAL from_collapse_limit = N` (PostgreSQL only; default: off)
  - **Default**: `IN`
  - **`IN`**: Simple IN clause with partition keys
  - **`VALUES`**: IN clause with VALUES construct
  - **`IN_SUBQUERY`**: IN clause with lazy subquery (recommended for large result sets)
  - **`TMP_TABLE_IN`**: Create temp table and use IN subquery
  - **`TMP_TABLE_JOIN`**: Create temp table and JOIN it to the fragment's key table
- `--join-every-table` - With `TMP_TABLE_JOIN` or `UNLOGGED_TABLE_JOIN`: join the key table to every table of a fragment instead of its key table
  - **Default**: off. Before 2026-11 the monitor joined every table; pass this flag to reproduce such runs
  - **Only for keys whose tables are all joined on the partition key**: a fragment whose tables are not (keys in `--skip-partition-key-joins`, dimension joins) is refused and runs unrestricted, counted as a failed lookup
- `--isolate-key-table-join` - With `TMP_TABLE_JOIN` or `UNLOGGED_TABLE_JOIN`: write the key table's side of the join as `COALESCE(k, k)`
  - **Default**: off, the join is written as before
  - **When**: the restricted table is unique on the key and larger than the key table; it keeps PostgreSQL from attaching the key table to the other tables equated on the key. Otherwise prefer the `*_IN` methods. See [The JOIN methods and the equivalence class](api_reference.md#the-join-methods-and-the-equivalence-class)
- `--population-form {distinct,exists}` - The text each fragment is executed in
  - **Default**: `distinct`, or `PARTITION_CACHE_POPULATION_FORM`: the fragment as it is
  - **exists**: on PostgreSQL, a fragment that joins a partition-join table runs as `SELECT DISTINCT p1.<key> FROM <partition-join table> AS p1 WHERE EXISTS (...)`, which can stop at the first match per key. The hash, the cache lookup, the queue and the stored query text stay the fragment's; a restriction (`--enable-cache-optimization`) goes on the partition-join table. With `--enable-duckdb-acceleration` the fragments run as they are, and so does the PostgreSQL queue processor (`pcache-postgresql-queue-processor`), which does not have this option. See `to_population_form` in the [API reference](api_reference.md)
- `--population-key-unique` - With `--population-form exists`: drop the outer `DISTINCT` for a partition-join table that holds each key once
  - **Not checked**: on a table that holds a key more than once the cached key sets stay right, but `postgresql_array` (lazy insertion) stores the duplicates and counts them
- `--min-cache-hits MIN_CACHE_HITS` - Minimum cache hits required for non-lazy optimization
  - **Default**: 1
  - **Note**: Only applies to non-lazy methods (IN, VALUES)
  - **Purpose**: Avoid optimization overhead for minimal cache hits
- `--max-restriction-keys N` - Only restrict a variant when the cached intersection has at most N keys. With a PostgreSQL cache handler the lazy path stays lazy and counts the keys with one extra query; other handlers take the non-lazy path
  - **Default**: no limit
  - **Purpose**: Skip restrictions that filter little; a restriction to most of the keys costs a long key list or temp table and saves almost nothing
  - **Sizing**: a fraction of the number of distinct partition keys, e.g. a quarter
  - **Note**: The lazy path never materializes the keys, so setting a limit uses the standard (materializing) path; `IN_SUBQUERY` is then applied as `IN`
- `--prefer-lazy-optimization` / `--no-prefer-lazy-optimization` - Prefer lazy methods when available
  - **Default**: `--prefer-lazy-optimization` (enabled)
  - **Purpose**: Use more efficient lazy subqueries with PostgreSQL backends
  - **Note**: Lazy methods don't materialize results upfront
  - **Backend Support**: PostgreSQL (Array, Bit, RoaringBit) supports lazy optimization; Redis and RocksDB backends use standard methods only

### Variant Generation Configuration
Controls how query variants are generated when processing original queries from the queue:

#### Distance Normalization
- `--bucket-steps STEPS` - Step size for normalizing distance conditions (number, JSON dict or JSON list)
  - **Default**: `1.0` (or `PARTITION_CACHE_BUCKET_STEPS` environment variable)

#### Partition Key Joins
- `--skip-partition-key-joins KEYS` - Comma-separated partition keys whose variants get no equality on the partition key between tables
  - **Default**: none (or `PARTITION_CACHE_SKIP_PARTITION_KEY_JOINS`); geometry keys always skip it
  - **Purpose**: Time-bucket keys used with temporal dilation; lookups skip these joins for them, so population must too or the hashes differ (see the API reference, "Temporal dilation")

#### Grid-Cell Spatial Keys
- `--grid-cell-size KEY=SIZE[,KEY=SIZE]` and `--geometry-column COL` - as for `pcache-add`. Fragments of the listed keys
  are generated with the cell projection and the grid lookup's flags, and always run without cache optimization (the
  plain integer lookup would not widen the sets). Entries whose backend is a bit handler are skipped with an error.

#### Constraint Modification
- `--add-constraints JSON` - Add constraints to specific tables
  - **Format**: JSON object mapping table names to constraint conditions
  - **Environment**: `PARTITION_CACHE_ADD_CONSTRAINTS`

- `--remove-constraints-all JSON` - Remove attributes from all query variants
  - **Format**: JSON array of attribute names to remove
  - **Environment**: `PARTITION_CACHE_REMOVE_CONSTRAINTS_ALL`

- `--remove-constraints-add JSON` - Remove attributes creating additional variants
  - **Format**: JSON array of attribute names to remove
  - **Environment**: `PARTITION_CACHE_REMOVE_CONSTRAINTS_ADD`

### Lazy Insertion & Query Logging
- `--disable-lazy-insertion` - Force traditional query execution instead of lazy insertion
  - **Default**: Lazy insertion enabled (when handler supports `set_cache_lazy`)
  - **Purpose**: Debug or compare execution strategies
  - **Note**: Lazy insertion wraps fragment SQL for server-side execution without materializing results
  - **Same database only**: lazy insertion runs the fragment on the cache handler's connection, so it is used only with `--db-backend postgresql` when that connection has the same host, port and database name as the data connection. Loopback spellings (`localhost`, `127.0.0.1`, `::1`) are one host; other host names count as the same host when the addresses they resolve to overlap (if a name does not resolve, they must be equal ignoring case); a Unix-socket directory never matches a TCP host. Otherwise fragments run on the data connection and a warning names both targets once; spatial datatypes, which need lazy insertion, fail (likewise `pcache-add --direct` with a spatial datatype)
- `--log-query-times LOG_FILE` - Log query execution times to CSV file
  - **Format**: CSV with columns for query hash, execution time, result count
  - **Purpose**: Performance analysis and profiling

### Configuration
- `--env ENV` - Environment file path
  - **Default**: `.env`
- `--close` - Exit once the work is done: both queues are empty, no original query is being decomposed and no fragment is running
  - **Purpose**: Batch runs that populate the cache from what was queued and then stop

### Examples

**Basic queue monitoring:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --max-processes 4
```

**High-performance setup:**
```bash
pcache-monitor \
  --cache-backend "redis_set" \
  --max-processes 8 \
  --max-pending-jobs 16 \
  --long-running-query-timeout 600 \
  --status-log-interval 30
```

**Development/debugging setup:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --max-processes 1 \
  --disable-optimized-polling \
  --status-log-interval 5
```

**Advanced variant generation:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --max-processes 4 \
  --bucket-steps 0.5 \
  --add-constraints '{"points": "active = true"}' \
  --remove-constraints-add '["size", "category"]'
```

**Memory-constrained setup:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --max-processes 4 \
  --max-pending-jobs 4 \
  --limit 1000 \
  --status-log-interval 15
```

**Cache-optimized setup:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --enable-cache-optimization \
  --cache-optimization-method IN_SUBQUERY \
  --max-processes 8
```

**Cache-optimized with thresholds:**
```bash
pcache-monitor \
  --cache-backend "redis_set" \
  --enable-cache-optimization \
  --cache-optimization-method IN \
  --min-cache-hits 5 \
  --no-prefer-lazy-optimization \
  --max-processes 4
```

**Force cache refresh when data has changed:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --force-recalculate \
  --max-processes 4
```

**Debug with query timing logs:**
```bash
pcache-monitor \
  --cache-backend "postgresql_array" \
  --max-processes 2 \
  --log-query-times execution_times.csv \
  --disable-cache-optimization
```

---

## pcache-postgresql-queue-processor

**PostgreSQL-native queue processor with pg_cron integration**

### Usage
```bash
pcache-postgresql-queue-processor [--env ENV] {command} [options]
```

### Global Options
- `--env ENV` - Environment file path
  - **Default**: `.env`

### Commands

#### setup - Initial Setup
```bash
pcache-postgresql-queue-processor setup
```
- Creates database objects (functions, tables, procedures)
- Sets up pg_cron job configuration
- **Prerequisites**: pg_cron extension must be installed

#### remove - Complete Removal
```bash
pcache-postgresql-queue-processor remove
```
- Removes pg_cron job
- Drops all processor-related database objects
- **Use case**: Clean uninstall

#### enable - Enable Processing
```bash
pcache-postgresql-queue-processor enable
```
- Activates the pg_cron job
- Starts automatic queue processing
- **Default schedule**: Every second

#### disable - Disable Processing
```bash
pcache-postgresql-queue-processor disable
```
- Deactivates the pg_cron job
- Stops automatic processing (manual processing still possible)

#### update-config - Update Configuration
```bash
pcache-postgresql-queue-processor update-config [--frequency DURATION] [--timeout DURATION] [--max-jobs COUNT]
```
- `--frequency DURATION` - Processing frequency (accepts seconds or duration format: `30`, `30s`, `5m`, `2h`, `1d`). pg_cron can schedule 1-59 seconds, whole minutes up to 59, whole hours up to 23 and one day; other values (e.g. `90`) are rejected. A step that does not divide the hour or the day restarts at each full hour or midnight (e.g. `7m` runs at :56 and again at :00, `23h` at 23:00 and 00:00)
- `--timeout DURATION` - Job timeout (accepts seconds or duration format: `30`, `30s`, `5m`, `2h`, `1d`)
- `--max-jobs COUNT` - Maximum concurrent jobs
- **Purpose**: Tune performance for your workload

#### status - Basic Status
```bash
pcache-postgresql-queue-processor status
```
- Shows job status (enabled/disabled)
- Reports basic queue statistics

#### status-detailed - Detailed Status
```bash
pcache-postgresql-queue-processor status-detailed
```
- Comprehensive status report
- Queue depths, processing rates, error statistics
- Recent job execution history

#### queue-info - Queue and Cache Information
```bash
pcache-postgresql-queue-processor queue-info
```
- Detailed information per partition key
- Cache hit rates and statistics
- Queue processing metrics

#### logs - View Processing Logs
```bash
pcache-postgresql-queue-processor logs [--limit LIMIT] [--status STATUS]
```
- `--limit LIMIT` (or `-n LIMIT`) - Number of log entries
  - **Default**: 50
- `--status STATUS` - Filter by status (`success`, `failed`, etc.)

#### manual-process - Manual Processing
```bash
pcache-postgresql-queue-processor manual-process [LIMIT]
```
- `LIMIT` - Maximum number of queue items to process (default: 100)
- Manually trigger one processing cycle
- **Use case**: Testing, development, troubleshooting

#### check-permissions - Verify pg_cron Permissions
```bash
pcache-postgresql-queue-processor check-permissions [--grant]
```
- Checks that required pg_cron permissions are granted
- `--grant` - Automatically grant missing permissions
- Exits 1 when the permissions are missing and could not be granted
- **Use case**: Diagnosing setup issues

#### verify - Verify Setup Integrity
```bash
pcache-postgresql-queue-processor verify
```
- Verifies all processor components are correctly installed
- Checks tables, functions, config rows, and cron job wiring
- Reports OK/FAIL for each component
- **Use case**: Post-setup validation, troubleshooting

### Examples

**Complete setup for production:**
```bash
# Initial setup
pcache-postgresql-queue-processor setup

# Configure for high-throughput
pcache-postgresql-queue-processor update-config --frequency 1 --max-jobs 10

# Enable processing
pcache-postgresql-queue-processor enable

# Monitor status
pcache-postgresql-queue-processor status-detailed
```

**Development and testing:**
```bash
# Setup without auto-processing
pcache-postgresql-queue-processor setup

# Manual processing for testing
pcache-postgresql-queue-processor manual-process

# Check logs for issues
pcache-postgresql-queue-processor logs --limit 20 --status failed
```

---

## pcache-postgresql-eviction-manager

**PostgreSQL cache eviction management with pg_cron integration**

### Usage
```bash
pcache-postgresql-eviction-manager [--env ENV] [--table-prefix PREFIX] {command}
```

### Global Options
- `--env ENV` - Environment file path
  - **Default**: `.env`
- `--table-prefix TABLE_PREFIX` - Cache table prefix
  - **Default**: From environment variables
  - **Purpose**: Support multiple cache instances

### Commands

#### setup - Setup Eviction System
```bash
pcache-postgresql-eviction-manager setup
```
- Creates eviction procedures and tables
- Sets up pg_cron job for automatic eviction
- **Prerequisites**: pg_cron extension

#### remove - Remove Eviction System
```bash
pcache-postgresql-eviction-manager remove
```
- Removes pg_cron job
- Drops eviction-related database objects

#### enable - Enable Automatic Eviction
```bash
pcache-postgresql-eviction-manager enable
```
- Activates automatic cache cleanup
- **Default schedule**: Configurable interval

#### disable - Disable Automatic Eviction
```bash
pcache-postgresql-eviction-manager disable
```
- Stops automatic eviction
- Manual eviction still available

#### update-config - Update Eviction Configuration
```bash
pcache-postgresql-eviction-manager update-config [--frequency DURATION] [--threshold COUNT] [--strategy {oldest,largest}]
```
- `--frequency DURATION` - Eviction frequency (accepts minutes or duration format: `60`, `30s`, `5m`, `2h`, `1d`; stored as minutes)
- `--threshold COUNT` - Cache size threshold to trigger eviction
- `--strategy {oldest,largest}` - Eviction strategy

#### status - Eviction Status
```bash
pcache-postgresql-eviction-manager status
```
- Shows eviction job status
- Reports recent eviction statistics

#### logs - View Eviction Logs
```bash
pcache-postgresql-eviction-manager logs [--limit LIMIT]
```
- `--limit LIMIT` - Number of log entries to show

#### manual-run - Manual Eviction
```bash
pcache-postgresql-eviction-manager manual-run
```
- Manually trigger eviction process
- **Use case**: Testing eviction policies

#### verify - Verify Setup Integrity
```bash
pcache-postgresql-eviction-manager verify
```
- Verifies all eviction components are correctly installed
- Checks tables, functions, config rows, and cron job wiring
- Reports OK/FAIL for each component
- **Use case**: Post-setup validation, troubleshooting

### Examples

**Production eviction setup:**
```bash
pcache-postgresql-eviction-manager setup
pcache-postgresql-eviction-manager enable
pcache-postgresql-eviction-manager status
```

**Multiple cache instances:**
```bash
pcache-postgresql-eviction-manager --table-prefix "app1_cache" setup
pcache-postgresql-eviction-manager --table-prefix "app2_cache" setup
```

---

## Best Practices

### Environment Management
- Use separate `.env` files for different environments (dev, staging, prod)
- Test environment configuration with `pcache-manage status env`
- Use `--env` parameter to switch between configurations
- A setting is taken from, in this order: the command-line flag, a variable already exported in the shell, the `--env` file (which also sets the defaults of flags such as `--bucket-steps`, as an exported `PARTITION_CACHE_*` variable does), the built-in default; the env file never overrides an exported variable

### Queue Processing
- **Development**: Use `pcache-monitor` for flexibility and debugging
- **Production**: Use `pcache-postgresql-queue-processor` for reliability and performance
- Monitor queue depths regularly to prevent backlogs

### Cache Management
- Set up regular maintenance with `pcache-manage maintenance prune`
- Use `pcache-manage cache overview` to monitor cache utilization
- Export cache before major changes: `pcache-manage cache export`

### Performance Optimization
- Tune `--max-processes` based on your database capacity
- Use `--disable-optimized-polling` only for troubleshooting
- Monitor long-running queries with appropriate timeouts

### Error Handling
- Regularly check logs: `pcache-postgresql-queue-processor logs --status failed`
- Use manual processing for debugging: `manual-process`
- Keep backups of working configurations

This comprehensive reference ensures you can effectively use all PartitionCache CLI features with full understanding of each parameter's purpose and impact.