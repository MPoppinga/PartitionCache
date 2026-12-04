# Queue System

## Overview

PartitionCache implements a sophisticated two-queue system that separates query processing into distinct phases for improved flexibility, performance, and reliability. The system supports multiple queue providers with advanced features like priority processing and partition key management.

## Architecture

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Client        │    │  Fragment       │    │  Execution      │
│   Applications  │    │  Processor      │    │  Workers        │
│                 │    │                 │    │                 │
│  ┌───────────┐  │    │  ┌───────────┐  │    │  ┌───────────┐  │
│  │ Original  │  │───▶│  │ Query     │  │───▶│  │ Database  │  │
│  │ Queries + │  │    │  │ Breakdown │  │    │  │ Execution │  │
│  │ Part. Key │  │    │  │ + Part.   │  │    │  │ + Caching │  │
│  └───────────┘  │    │  │ Key       │  │    │  └───────────┘  │
└─────────────────┘    │  └───────────┘  │    └─────────────────┘
         │              └─────────────────┘              │
         ▼                       │                       ▼
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│ Original Query  │    │ Processing      │    │ Query Fragment  │
│ Queue           │    │ Thread          │    │ Queue           │
│ (PostgreSQL/    │    │                 │    │ (PostgreSQL/    │
│  Redis)         │    │ - Fragments     │    │  Redis)         │
│                 │    │ - Optimization  │    │                 │
│ - Original SQL  │    │ - Validation    │    │ - Query Hash    │
│ - Partition Key │    │ - Partition Key │    │ - Partition Key │
│ - Priority*     │    │   Management    │    │ - Priority*     │
│ - User input    │    │                 │    │ - Ready to run  │
└─────────────────┘    └─────────────────┘    └─────────────────┘
                            * PostgreSQL only
```

## Queue Providers

### PostgreSQL Provider (Recommended)

**Features:**
- Priority-based processing with automatic increment for duplicates
- Partition key tracking in dedicated columns
- LISTEN/NOTIFY for real-time processing
- Comprehensive indexing for optimal performance
- **Non-blocking queue operations** for optimal performance:
  - All queue operations use non-blocking upsert functions for proper concurrency handling
  - Batch processing for fragment queues improves performance on large query sets
  - Priority increment for duplicates ensures important queries get processed first

**Configuration:**
See [CLI Reference - Global Options](cli_reference.md#global-options) for complete environment setup.

**Database Schema:**
```sql
-- Original Query Queue
CREATE TABLE original_query_queue (
    id SERIAL PRIMARY KEY,
    query TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    partition_datatype TEXT,
    priority INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(query, partition_key)
);

-- Query Fragment Queue
CREATE TABLE query_fragment_queue (
    id SERIAL PRIMARY KEY,
    query TEXT NOT NULL,
    hash TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    partition_datatype TEXT,
    cache_backend TEXT,
    priority INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(hash, partition_key)
);
```

### Redis Provider

**Features:**
- High-throughput FIFO processing
- Partition key support via JSON storage
- Network-distributed caching capability
- Lightweight for high-volume scenarios

**Configuration:**
See [CLI Reference - Global Options](cli_reference.md#global-options) for Redis queue setup.

## Queue Operations

### PostgreSQL Queue Operations

All PostgreSQL queue operations now use a unified approach for optimal performance and reliability:

#### Non-blocking Queue Functions
- **Method**: Non-blocking functions with `FOR UPDATE SKIP LOCKED`
- **Performance**: Optimal throughput with proper concurrency handling  
- **Behavior**: Duplicate entries increment priority counter appropriately
- **Batch Support**: Fragment queues use efficient batch upsert operations
- **Fallback**: Graceful degradation to traditional upsert if functions unavailable

#### Key Benefits
- **No Blocking**: Avoids row-level locks that could stall high-concurrency scenarios
- **Priority Management**: Ensures frequently requested queries get higher priority
- **Batch Efficiency**: Processes multiple fragments in single database calls
- **Concurrency Safe**: Proper handling of concurrent insertions and updates

**Technical Implementation:**
The priority functions use PostgreSQL's `FOR UPDATE NOWAIT` to avoid blocking when encountering rows locked by `FOR UPDATE SKIP LOCKED`. The non-blocking approach:
1. Tries `SELECT ... FOR UPDATE NOWAIT` to check if row exists
2. If row exists and unlocked → UPDATE priority
3. If row doesn't exist → INSERT with ON CONFLICT handling
4. If row is locked → Return 'skipped_locked'
5. Handle concurrent INSERT races → Return 'skipped_concurrent'
6. Any other error → Return 'error'

A push returns False, and logs at error level how many rows failed, if any row came back with a status other than
'inserted', 'updated', 'skipped_locked' or 'skipped_concurrent'. The two skipped statuses leave the item queued: the
row exists and a pop or another push holds it; only the priority increment is skipped.

**Python API for Priority Operations:**
```python
# Strategy 2: Priority operations
handler.push_to_original_query_queue_with_priority(query, partition_key, priority)
handler.push_to_query_fragment_queue_with_priority(query_hash_pairs, partition_key, priority)
```

The non-blocking functions (`non_blocking_fragment_queue_upsert()`, `non_blocking_original_queue_upsert()`) are automatically deployed during PostgreSQL queue handler initialization from `postgresql_queue_helper.sql`.

### Core Functions

#### `push_to_original_query_queue(query: str, partition_key: str = "partition_key", partition_datatype: str | None = None, queue_provider: str | None = None)`
Add original queries to the original query queue (uses Strategy 1):

```python
import partitioncache

# Add query with custom partition key (duplicates ignored)
partitioncache.push_to_original_query_queue(
    query="SELECT * FROM users WHERE age > 25",
    partition_key="user_id",
    partition_datatype="integer"
)
```

#### `push_to_query_variant_queue(query_hash_pairs: list[tuple[str, str]], partition_key: str = "partition_key", partition_datatype: str = "integer", queue_provider: str | None = None, cache_backend: str | None = None)`
Add processed query variants (query-hash pairs) to the query variant queue:

```python
# Add query variants with partition key
query_hash_pairs = [
    ("SELECT * FROM users WHERE age > 25 AND user_id = 1", "hash123"),
    ("SELECT * FROM users WHERE age > 25 AND user_id = 2", "hash456")
]
partitioncache.push_to_query_variant_queue(query_hash_pairs, "user_id", "integer")

# Add spatial query variants with explicit cache backend
partitioncache.push_to_query_variant_queue(
    query_hash_pairs, "spatial_key", "geometry",
    cache_backend="postgis_bbox"
)
```

> `push_to_query_fragment_queue` is a backward-compatible alias of `push_to_query_variant_queue` (same callable). New code should use `push_to_query_variant_queue`.

#### `pop_from_original_query_queue(queue_provider: str | None = None)`
Retrieve original queries for processing:

```python
# Returns (query, partition_key, partition_datatype) tuple or None; partition_datatype is None if none was pushed
result = partitioncache.pop_from_original_query_queue()
if result:
    query, partition_key, partition_datatype = result
    print(f"Processing query for partition: {partition_key}")
```

#### `pop_from_query_fragment_queue(queue_provider: str | None = None)`
Retrieve query fragments for execution:

```python
# Returns (query, hash, partition_key, partition_datatype, cache_backend) tuple or None; partition_datatype is None if none was pushed
result = partitioncache.pop_from_query_fragment_queue()
if result:
    query, hash_val, partition_key, partition_datatype, cache_backend = result
    print(f"Executing query {hash_val} for partition: {partition_key}")
    # cache_backend is None for non-spatial queries, or e.g. "postgis_bbox" for spatial
```

#### `get_queue_lengths(queue_provider: str | None = None)`
Monitor queue status:

```python
lengths = partitioncache.get_queue_lengths()
original_count = lengths.get("original_query_queue", 0)
fragment_count = lengths.get("query_fragment_queue", 0)
print(f"Original: {original_count}, Fragment: {fragment_count}")
```

## Processing Architecture

### Monitor Cache Queue

The monitor implements a sophisticated two-threaded architecture:

**Thread 1: Fragment Processor**
- Consumes `(query, partition_key, partition_datatype)` from original query queue
- Uses partition key from queue (not command line)
- Breaks down queries using `generate_all_query_hash_pairs()`
- Pushes fragments with partition key to query fragment queue
- If the push fails, puts the original query back into its queue once (error log with the query hash); a second failure drops it

**Thread 2: Execution Pool**
- Consumes `(query, hash, partition_key, partition_datatype, cache_backend)` from query fragment queue
- Executes fragments against database
- Stores results in cache with partition key tracking
- A fragment queued without a datatype uses the datatype registered for its partition key; for an unregistered key
  it runs without lazy insertion and the datatype is inferred from the result (an empty result gets the status 'failed')

With `--close` the monitor exits once both queues are empty, no original query is being decomposed and no fragment
is running.

### Usage Example

```bash
# Monitor queue processing (partition key comes from queue)
pcache-monitor \
    --db-backend postgresql \
    --cache-backend postgresql_array \
    --db-name mydb
```

## Priority System (PostgreSQL Only)

### Automatic Priority Increment

The PostgreSQL provider automatically handles priority for duplicate queries:

```sql
-- First insertion
INSERT INTO original_query_queue (query, partition_key, priority) 
VALUES ('SELECT * FROM table', 'key1', 1);

-- Duplicate insertion automatically increments priority
INSERT INTO original_query_queue (query, partition_key, priority) 
VALUES ('SELECT * FROM table', 'key1', 1) 
ON CONFLICT (query, partition_key) 
DO UPDATE SET 
    priority = original_query_queue.priority + 1,
    updated_at = CURRENT_TIMESTAMP;
```

### Queue Priority for Query Variants

The variant queue pops the highest priority first, across **all** queued queries, not only within one query. A new
variant gets its priority from the queue priority rule:

| Rule | Priority of a new variant | Pops first |
|---|---|---|
| `smallest_first` (default) | `10 - tables` | the smallest variants |
| `largest_first` | `tables` | the most specific variants |
| `none` | `1` | in push order |

`tables` is the number of tables in the variant's outer FROM, counted on the queued `SELECT DISTINCT` text. A
variant that is not a single SELECT gets priority 1 under every rule. Under every rule a push of a variant that is
already waiting adds 1. A query that is pushed again pushes all its variants again, so they all gain 1 and keep their
order; the variants of a query that is pushed more often can pop before variants of other queries that the rule would
put first. At equal priority the older variant pops first.

- **`smallest_first`** caches the small variants first, so `pcache-monitor --enable-cache-optimization` and
  `populate_query_variants(..., restrict=True)` can restrict the larger variants with their keys. A variant with more
  than 10 tables gets a priority below 0 (the column is a signed INTEGER, so the order still holds). The order is not
  fair across sizes: while small variants keep arriving, large ones wait.
- **`largest_first`** caches the most specific variant of each query first, the entry that a following query with the
  same or an extended pattern needs. It suits interactive sessions whose variants are executed by the PostgreSQL queue
  processor (pg_cron), which runs each variant without a cache restriction, so the small-first order gives it no
  restriction to use. With `pcache-monitor --enable-cache-optimization` the large variants find fewer cached
  relaxations to restrict them. While large variants keep arriving, small ones wait.
- **`none`** pushes every variant with priority 1, the behaviour before size priority.

Use the same setting for all clients of one queue. The rules use different scales, so variants pushed under different
rules interleave by number, not by size: a 3-table variant pushed with `largest_first` gets 3, as does a 7-table
variant pushed with `smallest_first`, and a variant pushed with `none` gets 1, as does a 9-table variant under
`smallest_first`.

Conditions do not enter the priority: `pcache-add --queue` and `pcache-monitor` push each query's variants in
`order_variants_for_population` order (tables, then conditions), and variants of one size and one query keep that
push order. With `pcache-add --queue-original` the monitor pushes the variants, so its setting applies.

The rule is `--queue-priority {smallest_first,largest_first,none}` on `pcache-add` and `pcache-monitor`, the
`queue_priority` argument of `push_to_query_variant_queue`, or the `QUERY_QUEUE_PRIORITY` environment variable. An
argument comes first, then `QUERY_QUEUE_PRIORITY`, then `QUERY_QUEUE_SIZE_PRIORITY`, else `smallest_first`. The older
switch stays as an alias: `--size-priority` / `QUERY_QUEUE_SIZE_PRIORITY=true` / `size_priority=True` is
`smallest_first`, and `--no-size-priority` / `QUERY_QUEUE_SIZE_PRIORITY=false` (or `0`, `no`) / `size_priority=False`
is `none`. Two settings of one level that name different rules, such as `--queue-priority largest_first
--size-priority` or `QUERY_QUEUE_PRIORITY=largest_first` with `QUERY_QUEUE_SIZE_PRIORITY=true`, raise a
`ValueError`; `pcache-add` and `pcache-monitor` refuse them at start. Settings of different levels are not compared:
an argument overrides both environment variables, so `--queue-priority largest_first` with
`QUERY_QUEUE_SIZE_PRIORITY=true` runs `largest_first`.

The rule only sets the priority at push time: the PostgreSQL queue processor and the handlers pop by priority as
before. `push_to_query_fragment_queue_with_priority` of the PostgreSQL handler keeps the priority it is given. The
Redis provider has no priorities and pops in push order; it ignores the rule and logs a warning once when a rule other
than `none` is asked for.

### Priority-Based Retrieval

Queries are processed in order of:
1. **Priority** (highest first)
2. **Creation time** (oldest first)

```sql
SELECT id, query, partition_key, priority
FROM original_query_queue
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

## CLI Tools

### Adding Queries to Queue

```bash
# Add to original query queue with partition key
pcache-add \
    --query "SELECT * FROM users WHERE age > 25" \
    --queue-original \
    --partition-key "user_id"

# Generate fragments and add directly to query fragment queue
pcache-add \
    --query "SELECT * FROM complex_query" \
    --queue \
    --partition-key "custom_partition_key"
```

### Queue Management

```bash
# Show queue statistics
pcache-manage queue count

# Clear all queues
pcache-manage queue clear

# Clear specific queues
pcache-manage queue clear --original
pcache-manage queue clear --fragment
```

## Advanced Features

### Concurrency Control

The system uses PostgreSQL's `SELECT FOR UPDATE SKIP LOCKED` pattern for optimal concurrency:

```sql
-- Multiple processors can run simultaneously without blocking
SELECT id, query, hash, partition_key, partition_datatype, cache_backend
FROM query_fragment_queue
ORDER BY priority DESC, created_at ASC
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

**Benefits:**
- No blocking operations between processors
- Automatic load distribution
- Optimal resource utilization
- Natural failover handling

### LISTEN/NOTIFY Support

PostgreSQL provider includes real-time notifications:

```sql
-- Triggers sent when new items are added
CREATE TRIGGER trigger_notify_original_query_insert
    AFTER INSERT ON original_query_queue
    FOR EACH ROW EXECUTE FUNCTION notify_original_query_insert();

CREATE TRIGGER trigger_notify_fragment_query_insert
    AFTER INSERT ON query_fragment_queue
    FOR EACH ROW EXECUTE FUNCTION notify_fragment_query_insert();
```

Applications can listen for immediate processing:

```python
import psycopg2
import select

# Assume conn is a psycopg2 connection
conn.set_isolation_level(psycopg2.extensions.ISOLATION_LEVEL_AUTOCOMMIT)
cur = conn.cursor()

# Listen for new queue items
cur.execute("LISTEN original_query_available;")
cur.execute("LISTEN query_fragment_available;")

# Process notifications
while True:
    if select.select([conn], [], [], 5) == ([], [], []):
        continue
    conn.poll()
    while conn.notifies:
        notify = conn.notifies.pop(0)
        if notify.channel == "query_fragment_available":
            # Process immediately
            process_queue_item()
```


## Monitoring and Debugging

### Queue Status Monitoring

```sql
-- PostgreSQL: Check queue depths and priorities
SELECT 
    'original_query_queue' as queue_type,
    partition_key,
    priority,
    COUNT(*) as item_count,
    MIN(created_at) as oldest_item,
    MAX(created_at) as newest_item
FROM original_query_queue 
GROUP BY partition_key, priority
UNION ALL
SELECT 
    'query_fragment_queue' as queue_type,
    partition_key,
    priority,
    COUNT(*) as item_count,
    MIN(created_at) as oldest_item,
    MAX(created_at) as newest_item
FROM query_fragment_queue 
GROUP BY partition_key, priority
ORDER BY queue_type, priority DESC;
```

```bash
# Redis: Check queue contents
redis-cli -h localhost -p 6379 llen partition_cache_queue_original_query
redis-cli -h localhost -p 6379 llen partition_cache_queue_fragment_query

# Inspect queue items
redis-cli -h localhost -p 6379 lrange partition_cache_queue_original_query 0 4
```

### Performance Monitoring
Use CLI tools to monitor queue processing rates
See [CLI Reference](cli_reference.md) for more details
Or use look up the queue lengths in the database:

```python
import time
import partitioncache

# Monitor processing rates
start_time = time.time()
initial_lengths = partitioncache.get_queue_lengths()
initial_incoming = initial_lengths.get("original_query_queue", 0)
initial_outgoing = initial_lengths.get("query_fragment_queue", 0)

# Wait and measure
time.sleep(60)
final_lengths = partitioncache.get_queue_lengths()
final_incoming = final_lengths.get("original_query_queue", 0)
final_outgoing = final_lengths.get("query_fragment_queue", 0)

# Calculate processing rates
elapsed = time.time() - start_time
incoming_rate = (initial_incoming - final_incoming) / elapsed * 60  # per minute
outgoing_rate = (initial_outgoing - final_outgoing) / elapsed * 60  # per minute

print(f"Incoming processing rate: {incoming_rate:.1f} items/minute")
print(f"Outgoing processing rate: {outgoing_rate:.1f} items/minute")
```

## Error Handling and Recovery

### Database Connection Issues

The system includes comprehensive error handling:

```python
try:
    result = partitioncache.pop_from_original_query_queue()
except Exception as e:
    logger.error(f"Queue operation failed: {e}")
    # Graceful degradation or retry logic
```

### Queue Corruption Recovery

**PostgreSQL:**
```sql
-- Check for orphaned items
SELECT COUNT(*) FROM original_query_queue 
WHERE created_at < NOW() - INTERVAL '24 hours';

-- Clean up old items if needed
DELETE FROM original_query_queue 
WHERE created_at < NOW() - INTERVAL '24 hours'
AND priority = 1;  -- Only clean up low-priority items
```

**Redis:**
```bash
# Check queue consistency
redis-cli -h localhost -p 6379 llen partition_cache_queue_original_query
redis-cli -h localhost -p 6379 llen partition_cache_queue_fragment_query

# Clear corrupted queues if needed
redis-cli -h localhost -p 6379 del partition_cache_queue_original_query
redis-cli -h localhost -p 6379 del partition_cache_queue_fragment_query
```

