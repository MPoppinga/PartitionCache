"""
Monitor the cache queue and add queries to the cache as they are added to the queue.
"""

import argparse
import concurrent.futures
import contextlib
import datetime
import os
import threading
import time
from typing import Any

import psycopg

from partitioncache.apply_cache import catalog_column_resolver
from partitioncache.cache_handler import get_cache_handler
from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy
from partitioncache.cache_handler.postgresql_abstract import PostgreSQLAbstractCacheHandler
from partitioncache.cli.common_args import (
    add_database_args,
    add_environment_args,
    add_grid_args,
    add_population_form_args,
    add_queue_priority_args,
    add_spatial_args,
    add_variant_generation_args,
    add_verbosity_args,
    check_grid_key,
    check_population_form_args,
    check_queue_priority_args,
    get_database_connection_params,
    grid_cell_size_for,
    lazy_insertion_refusal_for,
    load_env_file_before_parsing,
    load_environment_with_validation,
    parse_variant_generation_json_args,
    resolve_cache_backend,
    sql_dialect_for_backend,
)
from partitioncache.db_handler import get_db_handler
from partitioncache.logging_utils import configure_enhanced_logging, get_thread_aware_logger
from partitioncache.population import RestrictionCounts, restrict_with_cache
from partitioncache.query_accelerator import create_query_accelerator
from partitioncache.query_processor import generate_all_query_hash_pairs, hash_query, order_variants_for_population, to_population_form
from partitioncache.queue import (
    get_queue_lengths,
    pop_from_original_query_queue,
    pop_from_original_query_queue_blocking,
    pop_from_query_fragment_queue,
    pop_from_query_fragment_queue_blocking,
    push_to_original_query_queue,
    push_to_query_fragment_queue,
)
from partitioncache.queue_handler.size_priority import queue_priority_log, resolve_queue_priority
from partitioncache.spatial_grid import GRID_GENERATION_KWARGS

logger = get_thread_aware_logger("PartitionCache")


def _grid_kwargs(grid_size: float | None) -> dict[str, Any]:
    """``grid_cell_size`` only for grid keys, so the variant generation of every other key is called unchanged."""
    return {"grid_cell_size": grid_size} if grid_size is not None else {}


def variant_settings(args, constraint_args: tuple, partition_key: str, partition_datatype: str | None, geometry_column: str | None = None) -> dict[str, Any]:
    """The variant generation settings of a partition key, for the decomposition and the cache lookup alike.

    A fragment is restricted with the cached entries of the sub-variants the lookup generates from it. Generated
    with the settings of the decomposition, they are relaxations of the fragment. With other settings they need not
    be: a fragment of a key decomposed with skip_partition_key_joins=True, looked up with False, gets single-table
    variants of its other tables and variants with an added key join, whose entries can lack keys of the fragment.

    Args:
        args: Command line arguments.
        constraint_args: (add_constraints, remove_constraints_all, remove_constraints_add) as parsed from args.
        partition_key: The partition key of the query.
        partition_datatype: Its datatype; geometry keys are decomposed without partition key joins.
        geometry_column: The geometry column of spatial and grid keys.
    """
    add_constraints, remove_constraints_all, remove_constraints_add = constraint_args
    grid_size = grid_cell_size_for(args, partition_key)
    if grid_size is not None:
        auto_detect = GRID_GENERATION_KWARGS["auto_detect_partition_join"]
        skip_pk_joins = GRID_GENERATION_KWARGS["skip_partition_key_joins"]
    else:
        auto_detect = not args.no_auto_detect_partition_join
        skip_pk_joins = partition_datatype == "geometry" or partition_key in args.skip_partition_key_joins
    return {
        "min_component_size": args.min_component_size,
        "follow_graph": args.follow_graph,
        "keep_all_attributes": True,
        "auto_detect_partition_join": auto_detect,
        "max_component_size": args.max_component_size,
        "partition_join_table": args.partition_join_table,
        "bucket_steps": args.bucket_steps,
        "add_constraints": add_constraints,
        "remove_constraints_all": remove_constraints_all,
        "remove_constraints_add": remove_constraints_add,
        "skip_partition_key_joins": skip_pk_joins,
        "geometry_column": geometry_column,
        "max_conditions_removed": args.max_conditions_removed,
        **_grid_kwargs(grid_size),
    }


args: argparse.Namespace
# Parsed --add-constraints, --remove-constraints-all and --remove-constraints-add of this run; set in main()
constraint_args: tuple = (None, None, None)

# Global query accelerator instance
query_accelerator = None

# Initialize threading components
status_lock = threading.Lock()
active_futures: dict[concurrent.futures.Future, str] = {}  # Map of Future to query_hash
pool: concurrent.futures.ThreadPoolExecutor | None = None  # Initialize pool as None

# Query time logging lock and file handle
query_time_lock = threading.Lock()
query_time_file = None

# Phase 1 Optimization: Remove semaphore bottleneck to enable true 12-thread parallelism
# Note: Database connection pooling should be used instead of artificial threading limits


def initialize_query_time_logging():
    """Initialize query time logging file handle."""
    global query_time_file

    if hasattr(args, "log_query_times"):
        if args.log_query_times:
            try:
                # Open file in unbuffered append mode
                query_time_file = open(args.log_query_times, "a", encoding="utf-8", buffering=1)
            except Exception as e:
                logger.error(f"Failed to initialize query time logging: {e}")
                query_time_file = None
        else:
            logger.info("CSV logging disabled")
    else:
        logger.info("CSV logging missing")


def close_query_time_logging():
    """Close query time logging file handle."""
    global query_time_file
    if query_time_file:
        try:
            query_time_file.close()
            query_time_file = None
            logger.debug("Query time logging file closed")
        except Exception as e:
            logger.warning(f"Error closing query time logging file: {e}")


def log_query_time(query_hash: str, execution_time: float) -> None:
    """
    Log query hash and execution time to the specified log file.

    Args:
        query_hash: The hash identifier of the query
        execution_time: Execution time in seconds
    """

    if not query_time_file:
        logger.warning(f"No file handle (query_hash={query_hash})")
        return

    try:
        with query_time_lock:
            line = f"{query_hash},{execution_time:.6f}\n"
            query_time_file.write(line)
            query_time_file.flush()  # Force immediate write
            # Force OS-level flush for immediate disk write
            os.fsync(query_time_file.fileno())
            logger.info(f"{query_hash}, {execution_time:.6f}s written to CSV")
    except Exception as e:
        logger.error(f"Failed to log {query_hash}: {e}")


exit_event = threading.Event()  # Create an event to signal exit
fragment_processor_exit = threading.Event()  # Exit signal for fragment processor

# Add logging control variables
last_status_log_time = 0.0
status_log_interval = 10  # Log status every 10 seconds when idle


# Held by the decomposer from its pop of an original query to the push of the query's fragments. --close counts the
# queues under it, so no query can be popped between that count and the exit.
decomposition_lock = threading.Lock()

# Original queries put back after their fragments could not be pushed, as (query hash, partition key)
_requeued_original_queries: set[tuple[str, str]] = set()


def query_fragment_processor(args, constraint_args):
    """Thread function that decomposes and recomposes original queries into query variants and pushes them to the variant queue.

    Args:
        args: Command line arguments
        constraint_args: Tuple of (add_constraints, remove_constraints_all, remove_constraints_add)
    """
    logger.info("Starting query fragment processor thread")
    # Under --close the pop does not wait for new queries while it holds decomposition_lock: that would keep the
    # close check out; the decomposer waits outside the lock instead
    waits_in_pop = not getattr(args, "disable_optimized_polling", False) and not getattr(args, "close", False)

    while True:
        query_result = None
        try:
            with decomposition_lock:
                if exit_event.is_set():
                    break
                if waits_in_pop:
                    # Efficient blocking pop (LISTEN/NOTIFY for PostgreSQL, native blocking for Redis)
                    query_result = pop_from_original_query_queue_blocking(timeout=60)
                else:
                    query_result = pop_from_original_query_queue()
                if query_result is not None:
                    decompose_original_query(*query_result, args, constraint_args)
        except Exception as e:
            logger.error(f"Error in query fragment processor: {e}")
            time.sleep(1)  # Brief pause before retrying
            continue
        if query_result is None and not waits_in_pop:
            exit_event.wait(0.5)

    logger.info("Query fragment processor thread exiting")


def decompose_original_query(query: str, partition_key: str, partition_datatype: str | None, args, constraint_args) -> None:
    """Decompose an original query into query variants and push them to the variant queue.

    Args:
        query: The original query.
        partition_key: Its partition key.
        partition_datatype: The datatype of the partition key, None if the query was queued without one.
        args: Command line arguments.
        constraint_args: Tuple of (add_constraints, remove_constraints_all, remove_constraints_add).
    """
    logger.debug(f"Processing original query into query variants for partition_key: {partition_key} (datatype: {partition_datatype})")

    # Grid-cell keys: fragments select cells; the forced flags must match the grid lookup's
    grid_size = grid_cell_size_for(args, partition_key)
    if grid_size is not None:
        problem = check_grid_key(partition_key, partition_datatype, resolve_cache_backend(args))  # type: ignore[arg-type]
        if problem is not None:
            logger.error(f"Skipping query: {problem}")
            return

    # Detect spatial mode and resolve geometry column from handler
    is_spatial = partition_datatype == "geometry"
    resolved_backend = resolve_cache_backend(args) if is_spatial else None
    geometry_column = None
    if resolved_backend is not None:
        try:
            spatial_cache_handler = get_cache_handler(resolved_backend, singleton=True)
            geometry_column = getattr(spatial_cache_handler, "geometry_column", "geom")
        except Exception as e:
            logger.debug("Could not resolve geometry column from cache handler, using default 'geom': %s", e)
            geometry_column = "geom"
    elif grid_size is not None:
        geometry_column = getattr(args, "geometry_column", None) or "geom"

    # Process the query into query variants using the partition_key from queue
    query_hash_pairs = generate_all_query_hash_pairs(
        query,
        partition_key,
        warn_no_partition_key=not args.no_warn_partition_key,
        **variant_settings(args, constraint_args, partition_key, partition_datatype, geometry_column),
    )
    # Smallest variants first, so cache optimization can restrict the larger ones with them
    query_hash_pairs = order_variants_for_population(query_hash_pairs)
    logger.debug(f"Generated {len(query_hash_pairs)} query variants from original query")

    # Push variants to the variant queue using the partition_key and datatype from queue
    # For spatial queries, resolve and pass cache_backend so the processor knows which handler to use
    queue_cache_backend = resolved_backend
    success = push_to_query_fragment_queue(
        query_hash_pairs,
        partition_key,
        partition_datatype,
        cache_backend=queue_cache_backend,
        size_priority=getattr(args, "size_priority", None),
        queue_priority=getattr(args, "queue_priority", None),
    )
    if success:
        logger.debug(f"Pushed {len(query_hash_pairs)} query variants to the variant queue")
        if _requeued_original_queries:
            _requeued_original_queries.discard((hash_query(query), partition_key))
    else:
        _put_back_original_query(query, partition_key, partition_datatype, len(query_hash_pairs))


def _put_back_original_query(query: str, partition_key: str, partition_datatype: str | None, variant_count: int) -> None:
    """Put an original query whose variants could not all be pushed back into its queue, once; the second time drop it."""
    query_hash = hash_query(query)
    requeue_key = (query_hash, partition_key)
    failure = f"Failed to push the {variant_count} query variants of original query {query_hash} (partition key '{partition_key}')"
    if requeue_key in _requeued_original_queries:
        _requeued_original_queries.discard(requeue_key)
        logger.error(f"{failure} after it was put back once; the query is dropped")
    elif push_to_original_query_queue(query, partition_key, partition_datatype):
        _requeued_original_queries.add(requeue_key)
        logger.error(f"{failure}; put back into the original query queue for one more try")
    else:
        logger.error(f"{failure} and failed to put it back into the original query queue; the query is lost")


# Cache optimization method of the CLI -> method of the lazy path (IN means IN_SUBQUERY there) and of the eager path
_TABLE_METHODS = ("TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN")
LAZY_METHOD_MAP = {"IN": "IN_SUBQUERY", "IN_SUBQUERY": "IN_SUBQUERY", **{method: method for method in _TABLE_METHODS}}
EAGER_METHOD_MAP = {"IN": "IN", "VALUES": "VALUES", "IN_SUBQUERY": "IN", **{method: method for method in _TABLE_METHODS}}
JOIN_METHODS = ("TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN")

# Fragments by the outcome of their cache optimization in this run
restriction_counts = RestrictionCounts()
restriction_counts_lock = threading.Lock()


def apply_cache_optimization(
    query: str, query_hash: str, partition_key: str, partition_datatype: str | None, cache_handler, args, execution_query: str | None = None
) -> tuple[str, bool, dict]:
    """
    Restrict a fragment to the cached keys of its relaxations before it runs (``restrict_with_cache``).

    The lookup generates the fragment's sub-variants with the settings of the decomposition (``variant_settings``).
    Fragments pushed by another client are looked up with this monitor's settings, so it must run with the
    client's variant generation flags.

    Args:
        query: SQL query to potentially optimize
        query_hash: Hash of the original query
        partition_key: Partition key for the query
        partition_datatype: Datatype of the partition key
        cache_handler: Cache handler instance
        args: Command line arguments
        execution_query: The text the fragment runs in, if not ``query`` (its population form). The lookup uses
            ``query``; the restriction goes on ``execution_query``, which is also returned when nothing is restricted.

    Returns:
        tuple: (optimized_query, was_optimized, stats)
            - optimized_query: Either the original or optimized query
            - was_optimized: Whether optimization was applied
            - stats: Dictionary with optimization statistics
    """
    stats: dict[str, Any] = {"total_hashes": 0, "cache_hits": 0, "method_used": None}
    unrestricted = query if execution_query is None else execution_query

    if not args.enable_cache_optimization or args.disable_cache_optimization:
        return unrestricted, False, stats
    if partition_datatype == "geometry":
        # A spatial fragment would need the buffered spatial filter of a query, not a key list
        logger.debug(f"No cache optimization for {query_hash}: spatial key '{partition_key}'")
        return unrestricted, False, stats

    max_keys = args.max_restriction_keys
    # A key limit needs the key count: the PostgreSQL handlers count a lazy intersection, others take the eager path
    can_count = max_keys is None or isinstance(cache_handler, PostgreSQLAbstractCacheHandler)
    use_lazy = args.prefer_lazy_optimization and isinstance(cache_handler, AbstractCacheHandler_Lazy) and can_count
    method = (LAZY_METHOD_MAP if use_lazy else EAGER_METHOD_MAP).get(args.cache_optimization_method, "IN_SUBQUERY" if use_lazy else "IN")
    try:
        fold = _fold_mode(args.fold_key_subqueries)
        with _fold_column_resolver(fold, args) as column_resolver:
            restriction = restrict_with_cache(
                query,
                cache_handler,
                partition_key,
                variant_settings(args, constraint_args, partition_key, partition_datatype),
                lazy=use_lazy,
                method=method,
                max_restriction_keys=max_keys,
                min_cache_hits=args.min_cache_hits,
                join_every_table=args.join_every_table,
                isolate_key_table_join=args.isolate_key_table_join,
                planner_collapse_limit=args.planner_collapse_limit,
                fold_key_subqueries=fold,
                fold_column_resolver=column_resolver,
                sql_dialect=sql_dialect_for_backend(args.db_backend),
                execution_query=execution_query,
            )
    except Exception as e:
        logger.warning(f"Failed to apply cache optimization to {query_hash}: {e}")
        with restriction_counts_lock:
            restriction_counts.lookup_failed += 1
        return unrestricted, False, stats

    stats["total_hashes"] = restriction.generated
    stats["cache_hits"] = restriction.hits
    with restriction_counts_lock:
        if restriction.restricted:
            restriction_counts.restricted += 1
        else:
            restriction_counts.count_unrestricted(restriction.reason or "no_relaxation")
    if not restriction.restricted:
        logger.debug(f"No cache optimization for {query_hash}: {restriction.reason} ({restriction.hits}/{restriction.generated} cache hits)")
        return unrestricted, False, stats

    stats["method_used"] = restriction.method
    keys = "" if restriction.keys is None else f", {restriction.keys} keys"
    logger.info(f"Applied cache optimization to {query_hash}: {restriction.hits}/{restriction.generated} cache hits{keys}, method={restriction.method}")
    return restriction.query, True, stats


def _fold_mode(flag: str | None) -> bool | str:
    """The fold_key_subqueries value of a --fold-key-subqueries flag: off, True (integer) or "any_key_type"."""
    return {None: False, "integer": True}.get(flag, flag)  # type: ignore[return-value]


@contextlib.contextmanager
def _fold_column_resolver(fold: bool | str, args: argparse.Namespace):
    """A catalog resolver for folding, on a connection of its own to the queried database; None without folding.

    The fragment runs later on another connection (the db_handler or, with lazy insertion, the cache handler's), to
    the same database: its tables and views resolve alike. A new resolver per fragment, so that a schema change
    during a long run is not answered from a cache.
    """
    if not fold:
        yield None
        return
    backend = {"postgresql": "postgres", "mysql": "mysql", "sqlite": "sqlite"}.get(args.db_backend)
    if backend is None:
        yield None
        return
    handler = get_db_handler(backend, **get_database_connection_params(args))
    try:
        yield catalog_column_resolver(handler.execute, sql_dialect_for_backend(args.db_backend))
    finally:
        handler.close()


def _cache_optimization_enabled() -> bool:
    return bool(args.enable_cache_optimization and not args.disable_cache_optimization)


def log_restriction_counts(final: bool = False) -> None:
    """Log the restriction outcomes of this run; warn if fragments had relaxations but none was restricted."""
    with restriction_counts_lock:
        counts = RestrictionCounts(**vars(restriction_counts))
    logger.info(f"Cache optimization so far: {counts}")
    warning = counts.unrestricted_warning()
    if warning is not None and final:
        logger.warning(warning)


TERMINAL_STATUSES = frozenset({"timeout", "failed", "limit"})


def has_terminal_status(cache_handler, query_hash: str, partition_key: str) -> bool:
    """Whether the query has a status that keeps it from being run again: 'timeout', 'failed' or 'limit'."""
    status = cache_handler.get_query_status(query_hash, partition_key)
    if status in TERMINAL_STATUSES:
        logger.debug(f"Query {query_hash} skipped, it has the status '{status}'")
        return True
    return False


# The reasons against lazy insertion already logged, so each is logged once
_lazy_insertion_refusals: set[str] = set()
_lazy_insertion_lock = threading.Lock()


def lazy_insertion_refused(cache_backend: str, cache_handler) -> str | None:
    """Why fragments of this cache handler must not be stored by lazy insertion, or None; each reason is logged once."""
    reason = lazy_insertion_refusal_for(args, cache_handler)
    if reason is not None:
        message = f"Lazy insertion is not used for cache backend '{cache_backend}' because {reason}; fragments run on the data connection"
        with _lazy_insertion_lock:
            if message not in _lazy_insertion_refusals:
                _lazy_insertion_refusals.add(message)
                logger.warning(message)
    return reason


def _population_text(query: str, partition_key: str, args) -> str:
    """The text a fragment runs in: its EXISTS form with --population-form exists (``to_population_form``), else itself.

    The EXISTS form is for PostgreSQL's planner; with DuckDB acceleration a fragment runs as it is.
    """
    if args.enable_duckdb_acceleration:
        return query
    return to_population_form(query, partition_key, args.population_form, key_unique=args.population_key_unique, sql_dialect=sql_dialect_for_backend(args.db_backend))


def run_and_store_query(query: str, query_hash: str, partition_key: str, partition_datatype: str | None = None, item_cache_backend: str | None = None):
    """Worker function to execute and store a query."""
    logger.info(f"WORKER THREAD START: Processing query {query_hash}")

    original_query = query
    original_hash = query_hash
    cache_handler = None
    db_handler = None
    success = False

    try:
        cache_backend = item_cache_backend or resolve_cache_backend(args)
        cache_handler = get_cache_handler(cache_backend, singleton=True)
        logger.info(f"Got cache handler for {query_hash}")

        if not partition_datatype:
            # Queued without a datatype: use the registered one; for an unregistered key the non-lazy path below
            # infers it from the result (an empty result cannot be stored and gets the status 'failed')
            partition_datatype = cache_handler.get_datatype(partition_key)
            if partition_datatype is None:
                logger.info(f"No datatype for partition key '{partition_key}' in the queue or the cache: {query_hash} runs without lazy insertion")

        # The text the fragment runs in (--population-form); its hash, lookups and stored text stay the fragment's
        query_to_execute = _population_text(query, partition_key, args)
        optimization_applied = False
        optimization_stats = {}

        # A grid key's fragments select cells; the plain integer lookup of the optimization would restrict them
        # without the widening that keeps the restriction sound, so they always run unoptimized
        if args.enable_cache_optimization and not args.disable_cache_optimization and grid_cell_size_for(args, partition_key) is None:
            query_to_execute, optimization_applied, optimization_stats = apply_cache_optimization(
                query,
                query_hash,
                partition_key,
                partition_datatype,
                cache_handler,
                args,
                execution_query=None if query_to_execute == query else query_to_execute,
            )

        if partition_datatype is not None:
            logger.info(f"REGISTERING PARTITION KEY: Starting for {query_hash}, key={partition_key}, datatype={partition_datatype}")
            kwargs = {}
            if hasattr(cache_handler, "_get_partition_bitsize"):
                existing_bitsize = cache_handler._get_partition_bitsize(partition_key)  # type: ignore[attr-defined]
                if args.bitsize is not None:
                    kwargs["bitsize"] = args.bitsize
                    if existing_bitsize is not None and existing_bitsize < args.bitsize:  # never shrink: stored bit arrays would lose keys
                        logger.info(f"Updating bitsize from {existing_bitsize} to {args.bitsize} for partition '{partition_key}'")
                        cache_handler._set_partition_bitsize(partition_key, args.bitsize)  # type: ignore[attr-defined]
                elif existing_bitsize is not None:
                    # Use existing
                    kwargs["bitsize"] = existing_bitsize
                # else: use handler default
            elif hasattr(args, "bitsize") and args.bitsize is not None:
                kwargs["bitsize"] = args.bitsize
            cache_handler.register_partition_key(partition_key, partition_datatype, **kwargs)
            logger.info(f"PARTITION KEY REGISTERED: Successfully registered for {query_hash}")

        lazy_insertion_available = hasattr(cache_handler, "set_cache_lazy") and hasattr(cache_handler, "set_entry_lazy")
        # Lazy insertion stores the result without counting it, so --limit could not be applied; spatial
        # datatypes have no other path and are populated without the limit
        limit_applies = args.limit is not None and partition_datatype != "geometry"
        if args.limit is not None and not limit_applies:
            logger.warning(f"--limit is not applied to spatial datatype '{partition_datatype}' (query {query_hash}), it needs lazy insertion")
        lazy_insertion_allowed = (
            lazy_insertion_available
            and not args.force_recalculate
            and args.long_running_query_timeout == "0"
            and not args.disable_lazy_insertion
            and not limit_applies
            and partition_datatype is not None
        )
        # Lazy insertion runs the fragment on the cache handler's connection: only if that is the data database
        lazy_refusal = lazy_insertion_refused(cache_backend, cache_handler) if lazy_insertion_allowed else None
        use_lazy_insertion = lazy_insertion_allowed and lazy_refusal is None

        if use_lazy_insertion:
            logger.info(f"STARTING LAZY INSERTION: Beginning lazy insertion for query {query_hash}")

            logger.info(f"EXECUTING LAZY INSERTION: Calling set_entry_lazy for {query_hash}")
            t = time.perf_counter()
            try:
                # Not an isinstance check on AbstractCacheHandler_Lazy: rocksdict_h3_grouped
                # populates lazily without offering lazy intersection (see hasattr above).
                lazy_success = cache_handler.set_entry_lazy(original_hash, query_to_execute, original_query, partition_key)  # type: ignore[attr-defined]
                execution_time = time.perf_counter() - t
                if lazy_success:
                    logger.info(f"✅ LAZY INSERTION SUCCESS: Lazily stored {original_hash} in cache in {execution_time:.3f}s")
                    log_query_time(query_hash, execution_time)
                    success = True
                else:
                    logger.warning(f"⚠️ LAZY INSERTION FAILED: Lazy insertion failed for {original_hash}, falling back to traditional method")
                    log_query_time(f"{query_hash}_lazy_failed", execution_time)
            except psycopg.OperationalError as e:
                execution_time = time.perf_counter() - t
                if "statement timeout" in str(e) or "query_canceled" in str(e):
                    logger.info(f"Query {query_hash} is a long running query (detected during lazy insertion)")
                    log_query_time(f"{query_hash}_timeout", execution_time)
                    cache_handler.set_query_status(query_hash, partition_key, "timeout", query=original_query)
                    success = True
                else:
                    logger.error(f"Lazy insertion operational error for {original_hash}: {e}, falling back to traditional method")
                    log_query_time(f"{query_hash}_lazy_exception", execution_time)
            except Exception as lazy_insert_error:
                execution_time = time.perf_counter() - t
                logger.error(f"Lazy insertion exception for {original_hash}: {lazy_insert_error}, falling back to traditional method")
                log_query_time(f"{query_hash}_lazy_exception", execution_time)

        if not use_lazy_insertion or not success:
            # Spatial datatypes require lazy insertion - cannot fall back to execute + set_cache
            if not success and partition_datatype == "geometry":
                logger.error(f"Spatial datatype '{partition_datatype}' requires lazy insertion for query {query_hash}. "
                             + (f"It is not used because {lazy_refusal}." if lazy_refusal else "Ensure lazy insertion is enabled and the cache handler supports it."))
                return False

            logger.info(f"Beginning calculation for cache population for query {query_hash}")
            db_connection_params = get_database_connection_params(args)
            if args.db_backend == "postgresql":
                db_connection_params["timeout"] = args.long_running_query_timeout
                db_handler = get_db_handler("postgres", **db_connection_params)
                # TODO query_accelerator duckdb
            elif args.db_backend == "mysql":
                db_handler = get_db_handler("mysql", **db_connection_params)
            elif args.db_backend == "sqlite":
                db_handler = get_db_handler("sqlite", **db_connection_params)
            else:
                raise AssertionError("No db backend specified, querying not possible")

            execution_start = time.perf_counter()
            try:
                # Use DuckDB acceleration when available and enabled
                global query_accelerator
                if query_accelerator and args.enable_duckdb_acceleration and args.db_backend == "postgresql":
                    logger.info(f"Executing query via DuckDB acceleration with timeout={args.long_running_query_timeout}s")
                    result = query_accelerator.execute_query(query_to_execute)
                    execution_time = time.perf_counter() - execution_start
                    logger.info(f"DuckDB acceleration result: {len(result)} rows in {execution_time:.3f}s")
                else:
                    logger.info(f"Executing query via standard database handler with timeout={args.long_running_query_timeout}s")
                    result = set(db_handler.execute(query_to_execute))
                    execution_time = time.perf_counter() - execution_start
                    logger.info(f"Query {query_hash} returned {len(result)} results in {execution_time:.3f}s")

                log_query_time(query_hash, execution_time)

                if args.limit is not None and result is not None and len(result) >= args.limit:
                    logger.info(f"Query {query_hash} returned {len(result)} >= {args.limit} partition keys, not stored (status 'limit')")
                    cache_handler.set_query_status(query_hash, partition_key, "limit", query=original_query)
                else:
                    success_cache = cache_handler.set_cache(original_hash, result, partition_key)
                    success_query = cache_handler.set_query(original_hash, original_query, partition_key)
                    if success_cache and success_query:
                        logger.debug(f"Successfully stored {original_hash} in cache with {len(result)} results")
                    else:
                        logger.error(f"Failed to store {original_hash} in cache (cache_success={success_cache}, query_success={success_query})")
                        cache_handler.set_query_status(original_hash, partition_key, "failed", query=original_query)
                success = True

            except psycopg.OperationalError as e:
                execution_time = time.perf_counter() - execution_start if "execution_start" in locals() else 0
                error_msg = str(e).lower()
                if "timeout" in error_msg or "cancel" in error_msg:
                    logger.warning(f"QUERY TIMEOUT: Query {query_hash} was cancelled due to timeout after {execution_time:.2f}s")
                    log_query_time(f"{query_hash}_timeout", execution_time)
                    cache_handler.set_query_status(query_hash, partition_key, "timeout", query=original_query)
                    success = True
                else:
                    logger.error(f"QUERY EXECUTION ERROR: Failed to execute query for {query_hash} after {execution_time:.2f}s: {type(e).__name__}: {e}")
                    log_query_time(f"{query_hash}_error", execution_time)
                    cache_handler.set_query_status(query_hash, partition_key, "failed", query=original_query)
            except Exception as e:
                # Errors of the other DB backends (sqlite3, mysql.connector): nothing is cached, the
                # query is marked failed, so a failure never passes as an empty result
                execution_time = time.perf_counter() - execution_start
                logger.error(f"QUERY EXECUTION ERROR: Failed to execute query for {query_hash} after {execution_time:.2f}s: {type(e).__name__}: {e}")
                log_query_time(f"{query_hash}_error", execution_time)
                cache_handler.set_query_status(query_hash, partition_key, "failed", query=original_query)
            finally:
                if db_handler:
                    db_handler.close()
                    db_handler = None

    except Exception as e:
        logger.error(f"WORKER THREAD EXCEPTION: Error processing query {query_hash}: {str(e)}", exc_info=True)
        if cache_handler and "current transaction is aborted" in str(e):
            # The connection attribute is `db`. `_connection` exists on no handler, so this
            # recovery never actually ran: the connection stayed aborted and every later
            # statement on it failed too, including the set_query_status("failed") above --
            # which is why a failed fragment could leave no trace in the queries table.
            connection = getattr(cache_handler, "db", None)
            try:
                if connection is not None:
                    connection.rollback()
            except Exception as rollback_error:
                logger.warning(f"Failed to rollback transaction for {query_hash}: {rollback_error}")

    return success


def print_status(active, pending, original_query_queue=0, query_fragment_queue=0):
    logger.info(
        f"Active processes: {active}, Pending jobs: {pending}, Original query queue: {original_query_queue}, Query fragment queue: {query_fragment_queue}"
    )


def print_enhanced_status(active, queue_lengths, waiting_reason=None):
    """Enhanced status logging with queue sizes and waiting context."""
    original_queue = queue_lengths.get("original_query_queue", 0)
    fragment_queue = queue_lengths.get("query_fragment_queue", 0)

    status_msg = f"Active: {active}, Fragment Queue: {fragment_queue}, Original Queue: {original_queue}"

    if waiting_reason:
        status_msg += f" - {waiting_reason}"

    logger.info(status_msg)


def get_timeout_for_state(can_consume, exit_event_set, error_count=0):
    """Determine optimal timeout based on current system state."""
    if exit_event_set:
        return 0.1  # Quick exit during shutdown
    elif error_count > 0:
        return min(0.5 * (2**error_count), 5.0)  # Exponential backoff for errors
    elif can_consume:
        return 10.0  # Shorter blocking to allow periodic status checks
    else:
        return 0.1  # Short wait when waiting for capacity


def close_when_done(active: int) -> bool:
    """For --close: set exit_event if no worker is active, no decomposition is in flight and both queues are empty.

    Counts the queues while it holds decomposition_lock, which the decomposer holds from its pop of an original query
    to the push of the query's fragments and under which it checks exit_event before it pops. A failed count is not
    taken as empty.

    Args:
        active: The number of fragments the workers run.

    Returns:
        bool: True if exit_event was set.
    """
    if active > 0 or not decomposition_lock.acquire(blocking=False):
        return False
    try:
        lengths = get_queue_lengths()
        if lengths["original_query_queue"] != 0 or lengths["query_fragment_queue"] != 0:
            return False
        exit_event.set()
        return True
    except Exception as e:
        logger.error(f"Error counting the queues for --close: {e}")
        return False
    finally:
        decomposition_lock.release()


def fragment_executor():
    """Thread pool function that executes query variants from the variant queue."""
    global pool, last_status_log_time

    # Initialize cache handler for the main process
    main_cache_handler = get_cache_handler(args.cache_backend, singleton=True)

    # Error tracking for retry logic
    consecutive_errors = 0
    max_consecutive_errors = 5

    # Track previous fragment count to detect when queue becomes empty
    previous_fragment_count = None

    logger.info(f"Starting fragment executor threadpool -- Configuration: max_processes={args.max_processes}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.max_processes) as pool:
        while not exit_event.is_set():
            try:
                current_time = time.time()

                # Check for completed futures and clean them up
                with status_lock:
                    completed_futures = []
                    for future, query_hash in list(active_futures.items()):
                        if future.done():
                            completed_futures.append((future, query_hash))

                    # Process completed futures
                    for future, query_hash in completed_futures:
                        try:
                            result = future.result()
                            if result:
                                logger.info(f"Query {query_hash} completed successfully")
                            else:
                                logger.warning(f"Query {query_hash} completed with failure")
                        except Exception as e:
                            logger.error(f"Query {query_hash} failed with exception: {e}")

                        # Remove from active futures
                        del active_futures[future]
                        logger.info(f"Removed {query_hash} from active futures (remaining: {len(active_futures)})")

                    active = len(active_futures)

                # Get queue lengths for status
                try:
                    lengths = get_queue_lengths()
                    fragment_count = lengths["query_fragment_queue"]
                except Exception as e:
                    logger.error(f"Error getting queue lengths: {e}")
                    fragment_count = 0
                    lengths = {"original_query_queue": 0, "query_fragment_queue": 0}

                # Detect when queue becomes empty
                if previous_fragment_count is not None and previous_fragment_count > 0 and fragment_count == 0:
                    logger.info("Fragment queue has become empty - waiting for work")
                previous_fragment_count = fragment_count

                # Determine if we should log status
                should_log_status = False
                time_since_last_log = current_time - last_status_log_time

                # Log periodically based on interval
                if time_since_last_log >= args.status_log_interval:
                    should_log_status = True
                    last_status_log_time = current_time
                # Also log when significant changes occur
                elif active == 0 and fragment_count == 0 and previous_fragment_count > 0:
                    # Just became idle - log immediately (don't reset periodic timer)
                    should_log_status = True

                # Check if we should close
                if args.close and active == 0 and fragment_count == 0 and close_when_done(active):
                    logger.info(f"Closing cache at {datetime.datetime.now()}")
                    continue

                # Determine waiting reason for logging
                waiting_reason = None
                if active >= args.max_processes:
                    waiting_reason = "Waiting for thread capacity"
                elif fragment_count == 0:
                    waiting_reason = "Waiting for work"
                else:
                    waiting_reason = "Normal processing"

                if should_log_status:
                    print_enhanced_status(active, lengths, waiting_reason)
                    if _cache_optimization_enabled():
                        log_restriction_counts()

                # Submit new jobs if we have capacity
                while len(active_futures) < args.max_processes:
                    logger.debug(f"Attempting to submit job (active: {len(active_futures)}/{args.max_processes})")

                    # Get dynamic timeout based on state
                    can_consume = len(active_futures) < args.max_processes
                    timeout = get_timeout_for_state(can_consume, exit_event.is_set(), consecutive_errors)

                    # Try to get a job from the queue
                    fragment_result = None
                    if not args.disable_optimized_polling and can_consume:
                        # Check if we should use blocking vs non-blocking pop
                        # Use blocking pop only when we have active jobs (efficient while processing)
                        # Use non-blocking pop when idle to ensure responsive status logging
                        if len(active_futures) > 0:
                            # Use efficient blocking pop with shorter timeout
                            timeout = min(timeout, 2.0)
                            logger.debug(f"Attempting blocking pop with timeout={timeout:.1f}s (active: {len(active_futures)}/{args.max_processes})")
                            fragment_result = pop_from_query_fragment_queue_blocking(timeout=int(timeout))
                        else:
                            # When idle (no active jobs), use non-blocking pop to avoid blocking status logs
                            logger.debug("Attempting non-blocking pop (idle state for responsive logging)")
                            fragment_result = pop_from_query_fragment_queue()
                    elif can_consume:
                        # Use regular pop
                        fragment_result = pop_from_query_fragment_queue()
                    else:
                        # Can't consume right now
                        # Break from inner loop to check for completed futures
                        break

                    if fragment_result is None:
                        # No more jobs available or timeout
                        break

                    query, hash_value, partition_key, partition_datatype, item_cache_backend = fragment_result
                    logger.debug(f"Found query variant in variant queue: {hash_value}")

                    # Check if already in cache (unless force-recalculate)
                    if not args.force_recalculate and main_cache_handler.exists(hash_value, partition_key, check_query=False):
                        logger.debug(f"Query {hash_value} already in cache")
                        main_cache_handler.set_query(hash_value, query, partition_key)
                        log_query_time(f"{hash_value}_cache_hit", 0.0)
                        continue
                    elif args.force_recalculate and main_cache_handler.exists(hash_value, partition_key, check_query=False):
                        logger.info(f"Query {hash_value} exists in cache but force-recalculate is enabled")

                    # A variant that timed out, failed or exceeded --limit before has no cache entry but is not run
                    # again, like in the PostgreSQL queue processor (unless force-recalculate)
                    if not args.force_recalculate and has_terminal_status(main_cache_handler, hash_value, partition_key):
                        continue

                    # Check if not already being processed
                    if any(h == hash_value for h in active_futures.values()):
                        logger.debug(f"Query {hash_value} already in process")
                        continue

                    # Submit the job
                    with status_lock:
                        future = pool.submit(run_and_store_query, query, hash_value, partition_key, partition_datatype, item_cache_backend)
                        active_futures[future] = hash_value
                        logger.info(f"Submitted to threadpool: {hash_value} (active: {len(active_futures)})")

                # Reset error counter on successful iteration
                consecutive_errors = 0

                # Small sleep to prevent CPU spinning in tight loop
                time.sleep(0.05)  # 50ms - allows quick detection of completed futures

            except KeyboardInterrupt:
                logger.info("Received interrupt signal - initiating graceful shutdown")
                exit_event.set()  # Ensure the exit event is set

                # Graceful shutdown: wait for active threads to complete
                with status_lock:
                    active_count = len(active_futures)

                if active_count > 0:
                    logger.info(f"Waiting for {active_count} active threads to complete...")
                    pool.shutdown(wait=True)  # Wait for all processes to finish
                    logger.info("All active threads completed")

                break
            except Exception as e:
                consecutive_errors += 1
                logger.error(f"Error in fragment executor (consecutive errors: {consecutive_errors}): {e}")

                if consecutive_errors >= max_consecutive_errors:
                    logger.critical(f"Too many consecutive errors ({consecutive_errors}), shutting down")
                    exit_event.set()
                    break

                # Use exponential backoff for error recovery
                error_sleep = get_timeout_for_state(False, False, consecutive_errors)
                logger.info(f"Retrying in {error_sleep}s...")
                time.sleep(error_sleep)

    if _cache_optimization_enabled():
        log_restriction_counts(final=True)
    logger.info("Fragment executor exiting")


def validate_queue_configuration():
    """Validate that the queue configuration is properly set up."""
    from partitioncache.queue_handler import validate_queue_configuration

    return validate_queue_configuration()


def _log_execution_settings(args) -> None:
    """Log the cache optimization of the fragments (with the variant settings of its lookup) and the population form."""
    if args.enable_cache_optimization and not args.disable_cache_optimization:
        logger.info("- Cache optimization ENABLED:")
        logger.info(f"  - Method: {args.cache_optimization_method}")
        logger.info(f"  - Min cache hits: {args.min_cache_hits}")
        logger.info(f"  - Max restriction keys: {args.max_restriction_keys if args.max_restriction_keys is not None else 'no limit'}")
        logger.info(f"  - Prefer lazy: {args.prefer_lazy_optimization}")
        if args.planner_collapse_limit is not None:
            logger.info(f"  - Planner collapse limit: {args.planner_collapse_limit}")
        if args.cache_optimization_method in JOIN_METHODS:
            logger.info(f"  - Joined tables: {'every table (--join-every-table)' if args.join_every_table else 'the key table of each fragment'}")
            logger.info(f"  - Key table join: {'COALESCE(k, k), isolated (--isolate-key-table-join)' if args.isolate_key_table_join else 'k'}")
        # The lookup generates each fragment's sub-variants with these settings, also for fragments that another
        # client generated and pushed; generated with other settings, they find fewer cached relaxations
        settings = variant_settings(args, constraint_args, "<partition key>", None)
        settings.pop("geometry_column", None)
        settings["skip_partition_key_joins"] = f"for {sorted(args.skip_partition_key_joins)} and geometry keys"
        logger.info(f"  - Variant settings of decomposition and lookup: {settings}")
    if args.population_form != "distinct":
        unique = ", without the outer DISTINCT (--population-key-unique)" if args.population_key_unique else ""
        logger.info(f"- Population form: {args.population_form}{unique}")
        if args.enable_duckdb_acceleration:
            logger.warning("--population-form exists is for PostgreSQL: with --enable-duckdb-acceleration the fragments run as they are")


def main():
    # Argument defaults are read from the environment, so the --env file is loaded first
    load_env_file_before_parsing()
    parser = argparse.ArgumentParser(description="Monitor cache queue and process queries")

    # Processing configuration
    processing_group = parser.add_argument_group("processing options")
    processing_group.add_argument(
        "--close",
        action="store_true",
        default=False,
        help="Exit once both queues are empty, no original query is being decomposed and no fragment is running",
    )
    processing_group.add_argument("--max-processes", type=int, default=12, help="Max number of processes to use")
    processing_group.add_argument("--long-running-query-timeout", type=str, default="0", help="Timeout for long running queries")
    processing_group.add_argument("--limit", type=int, default=None, help="Limit the number of returned partition keys")
    processing_group.add_argument(
        "--status-log-interval", type=int, default=10, help="Interval in seconds for logging status when queues are empty (default: 10)"
    )
    processing_group.add_argument("--disable-optimized-polling", action="store_true", help="Disable optimized polling and use simple polling")
    processing_group.add_argument(
        "--force-recalculate", action="store_true", default=False, help="Force recalculation of queries even if they already exist in cache"
    )
    processing_group.add_argument("--log-query-times", type=str, help="Log query hash and execution time to specified file in CSV format: <hash>,<seconds>")
    processing_group.add_argument(
        "--disable-lazy-insertion", action="store_true", default=False, help="Disable lazy insertion and always use traditional query execution"
    )

    # Cache optimization configuration
    optimization_group = parser.add_argument_group("cache optimization options")
    optimization_group.add_argument(
        "--enable-cache-optimization", action="store_true", default=True, help="Enable cache-aware optimization for variant queries"
    )
    optimization_group.add_argument(
        "--disable-cache-optimization", action="store_true", default=False, help="Disable cache-aware optimization for variant queries"
    )
    optimization_group.add_argument(
        "--cache-optimization-method",
        type=str,
        default="IN",
        choices=["IN", "VALUES", "IN_SUBQUERY", *_TABLE_METHODS],
        help="Method for applying cache restrictions (default: IN); the UNLOGGED_TABLE_* methods need --db-backend postgresql",
    )
    optimization_group.add_argument(
        "--planner-collapse-limit",
        type=int,
        default=None,
        help="Begin each restricted fragment with SET LOCAL join_collapse_limit = N and SET LOCAL from_collapse_limit = N "
        "(PostgreSQL, TMP_TABLE_* and UNLOGGED_TABLE_* methods only; default: off)",
    )
    optimization_group.add_argument(
        "--fold-key-subqueries",
        nargs="?",
        const="integer",
        default=None,
        choices=["integer", "any_key_type"],
        help="Fold partition key subqueries (key IN (subquery)) into the key table of a TMP_TABLE_* or UNLOGGED_TABLE_* method: integer and decimal keys; with any_key_type also text and timestamp keys",
    )
    optimization_group.add_argument(
        "--join-every-table",
        action="store_true",
        default=False,
        help="With TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN: join the key table to every table of a fragment instead of its key table (the monitor's "
        "behavior before 2026-11). Only for keys whose tables are all joined on the partition key; other fragments run unrestricted",
    )
    optimization_group.add_argument(
        "--isolate-key-table-join",
        action="store_true",
        default=False,
        help="With TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN: write the key table's side of the join as COALESCE(k, k), so that PostgreSQL joins the key table to the restricted table and estimates it from that table's statistics instead of attaching it to any table equated on the partition key. For a restricted table that is unique on the key and larger than the key table; otherwise prefer the *_IN methods",
    )
    optimization_group.add_argument("--min-cache-hits", type=int, default=1, help="Minimum cache hits required for non-lazy optimization (default: 1)")
    optimization_group.add_argument(
        "--max-restriction-keys",
        type=int,
        default=None,
        help="Only restrict a variant when the cached intersection has at most this many keys; non-lazy optimization unless the cache is a "
        "PostgreSQL handler, which counts the keys with one extra query (default: no limit)",
    )
    optimization_group.add_argument("--prefer-lazy-optimization", action="store_true", default=True, help="Prefer lazy methods when available (default: True)")
    optimization_group.add_argument(
        "--no-prefer-lazy-optimization", dest="prefer_lazy_optimization", action="store_false", help="Disable preference for lazy optimization"
    )

    # Add common argument groups
    add_database_args(parser)
    add_environment_args(parser)
    add_variant_generation_args(parser)
    add_spatial_args(parser, include_buffer_distance=False)
    add_grid_args(parser)
    add_verbosity_args(parser)
    add_queue_priority_args(parser.add_argument_group("queue configuration"))

    # Cache backend argument with bitsize support
    cache_group = parser.add_argument_group("cache configuration")
    cache_group.add_argument("--cache-backend", type=str, help="Cache backend to use (if not specified, uses CACHE_BACKEND environment variable)")
    cache_group.add_argument("--bitsize", type=int, help="Bitsize for bit cache handlers (default: uses handler default or environment variable)")

    # DuckDB query acceleration options
    acceleration_group = parser.add_argument_group("query acceleration options")
    acceleration_group.add_argument(
        "--enable-duckdb-acceleration", action="store_true", default=False, help="Enable DuckDB in-memory query acceleration for PostgreSQL queries"
    )
    acceleration_group.add_argument("--preload-tables", type=str, help="Comma-separated list of PostgreSQL tables to preload into DuckDB for faster queries")
    acceleration_group.add_argument("--duckdb-memory-limit", type=str, default="2GB", help="Memory limit for DuckDB instance (default: 2GB)")
    acceleration_group.add_argument("--duckdb-threads", type=int, default=4, help="Number of threads for DuckDB processing (default: 4)")
    acceleration_group.add_argument(
        "--disable-acceleration-stats", action="store_true", default=False, help="Disable DuckDB acceleration performance statistics logging"
    )
    acceleration_group.add_argument(
        "--duckdb-database-path",
        type=str,
        default=":memory:",
        help="Path to a DuckDB database file to keep the preloaded tables in (default: ':memory:'). Tables already in the "
        "file are reused without reloading, a snapshot that misses later changes in PostgreSQL, unless --force-reload-tables is given",
    )
    acceleration_group.add_argument(
        "--force-reload-tables", action="store_true", default=False, help="Force reload tables from PostgreSQL even if they exist in DuckDB"
    )
    acceleration_group.add_argument(
        "--duckdb-read-unloaded-tables",
        action="store_true",
        default=False,
        help="Let DuckDB read tables that were not preloaded directly from PostgreSQL, instead of running such queries on PostgreSQL",
    )

    add_population_form_args(parser.add_argument_group("population options"))

    global args, constraint_args
    args = parser.parse_args()
    check_population_form_args(parser, args)
    if args.max_restriction_keys is not None and args.max_restriction_keys < 0:
        parser.error("--max-restriction-keys must not be negative")
    if args.join_every_table and args.cache_optimization_method not in JOIN_METHODS:
        parser.error("--join-every-table needs --cache-optimization-method TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN")
    if args.isolate_key_table_join and args.cache_optimization_method not in JOIN_METHODS:
        parser.error("--isolate-key-table-join needs --cache-optimization-method TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN")
    if args.fold_key_subqueries is not None and args.cache_optimization_method not in _TABLE_METHODS:
        parser.error("--fold-key-subqueries needs a TMP_TABLE_* or UNLOGGED_TABLE_* --cache-optimization-method")
    if args.planner_collapse_limit is not None:
        if args.planner_collapse_limit < 1:
            parser.error("--planner-collapse-limit must be a positive integer")
        if args.cache_optimization_method not in _TABLE_METHODS or args.db_backend != "postgresql":
            parser.error("--planner-collapse-limit needs --db-backend postgresql and a TMP_TABLE_* or UNLOGGED_TABLE_* method")
    if args.cache_optimization_method.startswith("UNLOGGED_TABLE") and args.db_backend != "postgresql":
        parser.error("the UNLOGGED_TABLE_* methods need --db-backend postgresql")

    # Configure enhanced logging with thread-aware formatting
    configure_enhanced_logging(verbose=getattr(args, "verbose", False), quiet=getattr(args, "quiet", False), logger_name="PartitionCache")

    logger.info(f"Starting main, Current Time: {datetime.datetime.now()}")
    if args.db_backend is None:
        raise ValueError("db_backend is required")

    # Load environment variables
    load_environment_with_validation(args.env_file)
    check_queue_priority_args(parser, args)

    # Parse JSON arguments for constraint modifications
    add_constraints, remove_constraints_all, remove_constraints_add = parse_variant_generation_json_args(args)
    constraint_args = (add_constraints, remove_constraints_all, remove_constraints_add)

    # Set cache backend if not specified
    if args.cache_backend is None:
        args.cache_backend = os.getenv("CACHE_BACKEND", "postgresql_bit")

    # Validate queue configuration (supports both PostgreSQL and Redis)
    try:
        is_valid = validate_queue_configuration()
        if not is_valid:
            raise ValueError("Invalid queue configuration")
        provider = os.environ.get("QUERY_QUEUE_PROVIDER", "postgresql")
        logger.info(f"Using queue provider: {provider}")
    except ValueError as e:
        logger.error(f"Queue configuration error: {e}")
        logger.error("For PostgreSQL queues, set: PG_QUEUE_HOST, PG_QUEUE_PORT, PG_QUEUE_USER, PG_QUEUE_PASSWORD, PG_QUEUE_DB")
        logger.error("For Redis queues, set: REDIS_HOST, REDIS_PORT, QUERY_QUEUE_REDIS_DB, QUERY_QUEUE_REDIS_QUEUE_KEY")
        logger.error("Set QUERY_QUEUE_PROVIDER to 'redis' to use Redis instead of PostgreSQL")
        raise

    # Initialize DuckDB query accelerator if enabled
    global query_accelerator
    preload_tables = []
    if args.enable_duckdb_acceleration:
        if args.db_backend != "postgresql":
            logger.warning("DuckDB acceleration only supports PostgreSQL backend, disabling acceleration")
            args.enable_duckdb_acceleration = False
        else:
            logger.info("Initializing DuckDB query accelerator...")

            # Parse preload tables
            if args.preload_tables:
                preload_tables = [table.strip() for table in args.preload_tables.split(",") if table.strip()]
                logger.info(f"Will preload {len(preload_tables)} tables: {preload_tables}")

            # Get database connection parameters for accelerator
            db_connection_params = get_database_connection_params(args)

            try:
                query_accelerator = create_query_accelerator(
                    postgresql_connection_params=db_connection_params,
                    preload_tables=preload_tables,
                    duckdb_memory_limit=args.duckdb_memory_limit,
                    duckdb_threads=args.duckdb_threads,
                    enable_statistics=not args.disable_acceleration_stats,
                    duckdb_database_path=args.duckdb_database_path,
                    read_unloaded_from_postgres=args.duckdb_read_unloaded_tables,
                    force_reload_tables=args.force_reload_tables,
                    query_timeout=float(args.long_running_query_timeout),
                )

                if query_accelerator:
                    # Preload tables if specified
                    if preload_tables:
                        success = query_accelerator.preload_tables()
                        if not success:
                            logger.warning("Failed to preload some tables, acceleration may be suboptimal")

                    logger.info("DuckDB query accelerator initialized successfully")
                else:
                    logger.warning("Failed to initialize DuckDB query accelerator, disabling acceleration")
                    args.enable_duckdb_acceleration = False

            except Exception as e:
                logger.error(f"Failed to initialize DuckDB query accelerator: {e}")
                logger.warning("Disabling DuckDB acceleration due to initialization failure")
                args.enable_duckdb_acceleration = False
                query_accelerator = None

    logger.info("Starting two-threaded queue monitoring system:")
    logger.info("- Thread 1: Decompose/recompose original queries into query variants")
    logger.info("- Thread 2: Execute query variants from the variant queue with enhanced consumption control")
    logger.info("- Partition keys are read from the queue instead of command line arguments")
    logger.info(f"- Configuration: max_processes={args.max_processes}")
    logger.info(f"- Queue provider: {provider}, Cache backend: {args.cache_backend}")
    logger.info(f"- Status logging interval: {args.status_log_interval}s")
    if args.disable_optimized_polling:
        logger.info("- Using regular polling (optimized polling disabled)")
    else:
        logger.info("- Using optimized polling with blocking queue operations")

    # Log DuckDB acceleration status
    if args.enable_duckdb_acceleration and query_accelerator:
        logger.info("- DuckDB query acceleration ENABLED:")
        logger.info(f"  - Memory limit: {args.duckdb_memory_limit}")
        logger.info(f"  - Threads: {args.duckdb_threads}")
        if preload_tables:
            logger.info(f"  - Preloaded tables: {len(preload_tables)} ({', '.join(preload_tables)})")
        else:
            logger.info("  - No tables preloaded")
        logger.info(f"  - Statistics: {'disabled' if args.disable_acceleration_stats else 'enabled'}")
    else:
        logger.info("- DuckDB query acceleration DISABLED")

    _log_execution_settings(args)

    logger.info(f"- Variant queue size priority: {queue_priority_log(resolve_queue_priority(args.queue_priority, args.size_priority))}")

    # Log lazy insertion configuration
    logger.info(f"- Lazy insertion: {'DISABLED' if args.disable_lazy_insertion else 'ENABLED (when conditions met)'}")
    if not args.disable_lazy_insertion:
        logger.info("  - Conditions: timeout=0, no force-recalculate, handler supports lazy methods")

    # Initialize query time logging
    initialize_query_time_logging()

    # Start the query fragment processor thread
    fragment_processor_thread = threading.Thread(target=query_fragment_processor, args=(args, constraint_args), daemon=True)
    fragment_processor_thread.start()

    # Start the fragment executor in the main thread
    try:
        fragment_executor()
    except KeyboardInterrupt:
        logger.info("Received interrupt signal, shutting down...")
        exit_event.set()
    except Exception as e:
        logger.error(f"Fatal error in fragment executor: {e}")
        exit_event.set()
        raise
    finally:
        # Ensure cleanup happens even if there's an error
        try:
            # Wait for fragment processor thread to finish
            fragment_processor_thread.join(timeout=5)

            # Clean up query accelerator
            if query_accelerator:
                logger.info("Shutting down DuckDB query accelerator...")
                query_accelerator.close()

            # Close query time logging
            close_query_time_logging()
        except Exception as cleanup_error:
            logger.error(f"Error during cleanup: {cleanup_error}")

    logger.info("Monitor cache queue shutting down")


if __name__ == "__main__":
    main()
