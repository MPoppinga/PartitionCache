"""
CLI tool to add queries to the cache either directly or via the queue.
"""

import argparse
import os
from logging import getLogger
from typing import Any

import partitioncache
from partitioncache.cli.common_args import (
    add_cache_args,
    add_database_args,
    add_environment_args,
    add_grid_args,
    add_population_form_args,
    add_queue_args,
    add_spatial_args,
    add_variant_generation_args,
    add_verbosity_args,
    check_grid_key,
    check_population_form_args,
    check_queue_priority_args,
    configure_logging,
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
from partitioncache.population import populate_query_variants
from partitioncache.query_processor import (
    clean_query,
    generate_all_query_hash_pairs,
    hash_query,
    order_variants_for_population,
    query_contains_top_level_outer_join,
    to_population_form,
)
from partitioncache.spatial_grid import GRID_GENERATION_KWARGS

logger = getLogger("PartitionCache")


def _grid_kwargs(grid_size: float | None) -> dict[str, Any]:
    """``grid_cell_size`` only for grid keys, so the variant generation of every other key is called unchanged."""
    return {"grid_cell_size": grid_size} if grid_size is not None else {}


def _generation_settings(args: argparse.Namespace) -> tuple[float | None, bool, bool]:
    """(grid cell size, auto_detect_partition_join, skip_partition_key_joins) for variant generation.

    A grid key forces the flags its lookup uses (spatial_grid.GRID_GENERATION_KWARGS), otherwise the
    population would generate other fragments than the lookup searches for.
    """
    grid_size = grid_cell_size_for(args, args.partition_key)
    if grid_size is None:
        is_spatial = args.partition_datatype == "geometry"
        return None, not args.no_auto_detect_partition_join, is_spatial or args.partition_key in args.skip_partition_key_joins
    return grid_size, GRID_GENERATION_KWARGS["auto_detect_partition_join"], GRID_GENERATION_KWARGS["skip_partition_key_joins"]


def _exit_if_grid_key_invalid(args: argparse.Namespace, grid_size: float | None) -> None:
    if grid_size is None:
        return
    problem = check_grid_key(args.partition_key, args.partition_datatype, resolve_cache_backend(args))
    if problem is None and args.no_recompose:
        problem = f"grid key '{args.partition_key}' needs recomposition: --no-recompose would store the query's own rows, not cells"
    if problem is not None:
        logger.error(problem)
        exit(1)


def main():
    # Argument defaults are read from the environment, so the --env file is loaded first
    load_env_file_before_parsing()
    parser = argparse.ArgumentParser(description="Add queries to the partition cache either directly or via the queue")

    # Query configuration
    query_group = parser.add_argument_group("query configuration")
    query_group.add_argument("--query", type=str, help="SQL query to cache")
    query_group.add_argument("--query-file", type=str, help="Path to file containing a SQL query to add to cache")
    query_group.add_argument(
        "--no-recompose",
        action="store_true",
        help="Do not recompose the query before adding to cache, the query is added as is to the cache or variant queue"
    )


    # Execution mode configuration
    mode_group = parser.add_argument_group("execution mode")
    mode_group.add_argument("--queue", action="store_true", help="Add query variants to the variant queue instead of executing directly")
    mode_group.add_argument("--queue-original", action="store_true", help="Add query to original query queue instead of the variant queue")
    mode_group.add_argument("--direct", action="store_true", help="Calculate query variants directly instead of using the incoming queue")
    mode_group.add_argument(
        "--restrict-variants",
        action="store_true",
        help="With --direct: execute variants smallest first and restrict each to the keys of its already populated relaxations",
    )
    mode_group.add_argument(
        "--max-restriction-keys",
        type=int,
        default=None,
        help="With --direct: only restrict a variant when the intersection has at most this many keys (implies --restrict-variants)",
    )
    mode_group.add_argument(
        "--restriction-method",
        default="IN",
        choices=["IN", "VALUES", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN"],
        help="With --restrict-variants: how the keys restrict a variant (default: IN); UNLOGGED_TABLE_* needs --db-backend postgresql",
    )
    mode_group.add_argument(
        "--planner-collapse-limit",
        type=int,
        default=None,
        help="With a TMP_TABLE_* or UNLOGGED_TABLE_* --restriction-method: begin each restricted variant with SET LOCAL "
        "join_collapse_limit = N and from_collapse_limit = N (PostgreSQL only)",
    )
    mode_group.add_argument(
        "--fold-key-subqueries",
        nargs="?",
        const="integer",
        default=None,
        choices=["integer", "any_key_type"],
        help="With a TMP_TABLE_* or UNLOGGED_TABLE_* --restriction-method: fold partition key subqueries (key IN (subquery)) into the key table of a TMP_TABLE_* or UNLOGGED_TABLE_* method: integer and decimal keys; with any_key_type also text and timestamp keys",
    )
    mode_group.add_argument(
        "--join-every-table",
        action="store_true",
        default=False,
        help="With --restriction-method TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN: join the key table to every table of a variant instead of its key "
        "table; only for keys whose tables are all joined on the partition key",
    )
    mode_group.add_argument(
        "--isolate-key-table-join",
        action="store_true",
        default=False,
        help="With --restriction-method TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN: write the key table's side of the join as COALESCE(k, k), so that PostgreSQL joins the key table to the restricted table and estimates it from that table's statistics instead of attaching it to any table equated on the partition key. For a restricted table that is unique on the key and larger than the key table; otherwise prefer the *_IN methods",
    )

    # Add common argument groups
    add_cache_args(parser, require_partition_key=True)
    add_database_args(parser)
    add_queue_args(parser)
    add_spatial_args(parser, include_buffer_distance=False)
    add_grid_args(parser)
    add_variant_generation_args(parser)
    add_environment_args(parser)
    add_verbosity_args(parser)
    add_population_form_args(parser.add_argument_group("population options (--direct)"))

    args = parser.parse_args()
    check_population_form_args(parser, args)
    if args.max_restriction_keys is not None and args.max_restriction_keys < 0:
        parser.error("--max-restriction-keys must not be negative")
    if (args.restrict_variants or args.max_restriction_keys is not None) and not args.direct:
        parser.error("--restrict-variants and --max-restriction-keys require --direct")
    if args.fold_key_subqueries is not None and not args.restriction_method.startswith(("TMP_TABLE", "UNLOGGED_TABLE")):
        parser.error("--fold-key-subqueries needs a TMP_TABLE_* or UNLOGGED_TABLE_* --restriction-method")
    if args.join_every_table and args.restriction_method not in ("TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN"):
        parser.error("--join-every-table needs --restriction-method TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN")
    if args.isolate_key_table_join and args.restriction_method not in ("TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN"):
        parser.error("--isolate-key-table-join needs --restriction-method TMP_TABLE_JOIN or UNLOGGED_TABLE_JOIN")
    if args.planner_collapse_limit is not None and (args.planner_collapse_limit < 1 or not args.restriction_method.startswith(("TMP_TABLE", "UNLOGGED_TABLE"))):
        parser.error("--planner-collapse-limit needs a positive integer and a TMP_TABLE_* or UNLOGGED_TABLE_* --restriction-method")

    # Configure logging based on verbosity
    configure_logging(args)
    if args.population_form != "distinct" and not args.direct:
        logger.warning("--population-form applies to --direct; queued variants run in the form of the pcache-monitor that executes them")

    # Load environment variables with validation
    load_environment_with_validation(args.env_file)
    check_queue_priority_args(parser, args)

    # Parse JSON arguments for constraint modifications
    add_constraints, remove_constraints_all, remove_constraints_add = parse_variant_generation_json_args(args)

    # Validate mutually exclusive options for execution mode
    queue_options = [args.queue, args.direct, args.queue_original]
    if sum(queue_options) != 1:
        logger.error("Only one of --queue, --direct or --queue-original can be specified")
        exit(1)

    # Validate query source options
    query_options = [args.query is not None, args.query_file is not None]
    if sum(query_options) != 1:
        logger.error("Only one of --query or --query-file can be provided")
        exit(1)

    if args.query_file:
        with open(args.query_file) as f:
            query = f.read()
    else:
        query = args.query

    # Every mode would end with zero cache entries, and the queue modes would still report
    # the query as queued. Say so once and stop instead.
    if query_contains_top_level_outer_join(query):
        logger.warning(
            "Query contains a top-level outer join (LEFT/RIGHT/FULL). PartitionCache does not cache "
            "such queries: the inner-join rewrite could exclude valid partitions. Nothing was queued "
            "or stored; run the query without cache restrictions."
        )
        return

    # Determine queue provider
    queue_provider = getattr(args, 'queue_provider', None) or os.getenv("QUERY_QUEUE_PROVIDER", "postgresql")

    if args.queue_original:
        success = partitioncache.push_to_original_query_queue(query, args.partition_key, args.partition_datatype, queue_provider)
        if success:
            logger.info("Query successfully added to original query queue")
        else:
            logger.error("Failed to add query to original query queue")
            exit(1)

    elif args.queue:  # Add to queue for async processing
        is_spatial = args.partition_datatype == "geometry"
        grid_size, auto_detect, skip_pk_joins = _generation_settings(args)
        _exit_if_grid_key_invalid(args, grid_size)

        # Resolve cache backend to store with queue item (important for spatial routing)
        queue_cache_backend = resolve_cache_backend(args) if is_spatial else None

        if not args.no_recompose:  # Recompose into query variants and add to the variant queue for async processing
            # Resolve geometry column for spatial datatypes
            geometry_column = None
            if is_spatial:
                geometry_column = args.geometry_column
                if not geometry_column:
                    # Try to get from cache handler config
                    try:
                        cache_handler = partitioncache.get_cache_handler(resolve_cache_backend(args), singleton=True)
                        geometry_column = getattr(cache_handler, "geometry_column", "geom")
                    except Exception as e:
                        logger.debug("Could not resolve geometry column from cache handler, using default 'geom': %s", e)
                        geometry_column = "geom"
            elif grid_size is not None:
                geometry_column = args.geometry_column or "geom"

            query_hash_pairs = generate_all_query_hash_pairs(
                query,
                args.partition_key,
                min_component_size=args.min_component_size,
                follow_graph=args.follow_graph,
                keep_all_attributes=True,
                auto_detect_partition_join=auto_detect,
                max_component_size=args.max_component_size,
                partition_join_table=args.partition_join_table,
                warn_no_partition_key=not args.no_warn_partition_key,
                bucket_steps=args.bucket_steps,
                add_constraints=add_constraints,
                remove_constraints_all=remove_constraints_all,
                remove_constraints_add=remove_constraints_add,
                skip_partition_key_joins=skip_pk_joins,
                geometry_column=geometry_column,
                max_conditions_removed=args.max_conditions_removed,
                **_grid_kwargs(grid_size),
            )
            # Smallest variants first, so the monitor's cache optimization can restrict the larger ones with them
            query_hash_pairs = order_variants_for_population(query_hash_pairs)
            success = partitioncache.push_to_query_fragment_queue(
                query_hash_pairs,
                args.partition_key,
                args.partition_datatype,
                queue_provider,
                cache_backend=queue_cache_backend,
                size_priority=args.size_priority,
                queue_priority=args.queue_priority,
            )
        else:  # Push the cleaned query as a single variant (no recomposition)
            query = clean_query(query)
            query_hash_pairs = [(query, hash_query(query))]
            success = partitioncache.push_to_query_fragment_queue(
                query_hash_pairs,
                args.partition_key,
                args.partition_datatype,
                queue_provider,
                cache_backend=queue_cache_backend,
                size_priority=args.size_priority,
                queue_priority=args.queue_priority,
            )
        if success:
            logger.info("Query successfully added to query variant queue")
        else:
            logger.error("Failed to add query to query variant queue")
            exit(1)

    elif args.direct:  # Execute directly
        is_spatial = args.partition_datatype == "geometry"
        grid_size, auto_detect, skip_pk_joins = _generation_settings(args)
        _exit_if_grid_key_invalid(args, grid_size)

        if not args.no_recompose:
            logger.warning("Direct mode with recomposing may take a long time on large queries, consider using the queue instead")

        try:
            # Resolve cache backend and database connection
            cache_backend = resolve_cache_backend(args)

            # Initialize cache handler using API with proper bitsize handling
            cache_handler = partitioncache.get_cache_handler(cache_backend, singleton=True)
            kwargs = {}
            if hasattr(cache_handler, '_get_partition_bitsize'):
                existing_bitsize = cache_handler._get_partition_bitsize(args.partition_key)  # type: ignore[attr-defined]
                if args.bitsize is not None:
                    kwargs['bitsize'] = args.bitsize
                    if existing_bitsize is not None and existing_bitsize < args.bitsize:  # never shrink: stored bit arrays would lose keys
                        logger.info(f"Updating bitsize from {existing_bitsize} to {args.bitsize} for partition '{args.partition_key}'")
                        cache_handler._set_partition_bitsize(args.partition_key, args.bitsize)  # type: ignore[attr-defined]
                elif existing_bitsize is not None:
                    kwargs['bitsize'] = existing_bitsize
            elif hasattr(args, 'bitsize') and args.bitsize is not None:
                kwargs['bitsize'] = args.bitsize
            cache = partitioncache.create_partitioncache_helper(cache_handler, args.partition_key, args.partition_datatype, **kwargs)

            # Resolve geometry column for spatial datatypes
            geometry_column = None
            if is_spatial:
                geometry_column = args.geometry_column or getattr(cache_handler, "geometry_column", "geom")
            elif grid_size is not None:
                geometry_column = args.geometry_column or "geom"

            # Generate the variants with these settings; restricted population looks up each variant with them too
            variant_settings = {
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
            if not args.no_recompose:
                logger.debug("Recomposing query")

                # Generate query-hash pairs
                query_hash_pairs = generate_all_query_hash_pairs(query, args.partition_key, warn_no_partition_key=not args.no_warn_partition_key, **variant_settings)

            else:
                query = clean_query(query)
                query_hash_pairs = [(query, hash_query(query))]

            logger.debug(f"Found {len(query_hash_pairs)} subqueries to process")
            if not query_hash_pairs:
                logger.warning("No query variants were generated for the query; nothing was stored")
            store_failures = 0

            if is_spatial:
                # Spatial mode: use lazy insertion (the handler wraps variant queries with H3/BBox SQL)
                if not hasattr(cache_handler, "set_cache_lazy"):
                    logger.error(f"Spatial datatype '{args.partition_datatype}' requires a handler with set_cache_lazy support")
                    exit(1)
                # The handler runs the variants on its own connection, which must be the data database
                lazy_refusal = lazy_insertion_refusal_for(args, cache_handler)
                if lazy_refusal is not None:
                    logger.error(
                        f"Spatial datatype '{args.partition_datatype}' needs lazy insertion, which runs the variants on the cache handler's "
                        f"connection, but {lazy_refusal}"
                    )
                    exit(1)

                for fragment_query, hash_value in query_hash_pairs:
                    if cache.exists(hash_value):
                        logger.debug(f"Query {hash_value} already in cache")
                        cache.set_query(hash_value, fragment_query)
                        continue

                    success = cache_handler.set_cache_lazy(hash_value, fragment_query, args.partition_key)
                    if success:
                        cache.set_query(hash_value, fragment_query)
                        logger.debug(f"Lazily stored spatial query {hash_value}")
                    else:
                        store_failures += 1
                        logger.warning(f"Failed to lazily store spatial query {hash_value}")

                cache.close()
            else:
                # Standard mode: execute variant queries via db_handler and store results
                db_connection_params = get_database_connection_params(args)

                if args.db_backend == "postgresql":
                    db_handler = get_db_handler("postgres", **db_connection_params)
                elif args.db_backend == "mysql":
                    db_handler = get_db_handler("mysql", **db_connection_params)
                elif args.db_backend == "sqlite":
                    db_handler = get_db_handler("sqlite", **db_connection_params)
                else:
                    raise ValueError(f"Unsupported database backend: {args.db_backend}")

                population_failed = False
                if args.restrict_variants or args.max_restriction_keys is not None:
                    stats = populate_query_variants(
                        query_hash_pairs,
                        args.partition_key,
                        cache_handler,
                        db_handler,
                        max_restriction_keys=args.max_restriction_keys,
                        method=args.restriction_method,
                        sql_dialect=sql_dialect_for_backend(args.db_backend),
                        variant_settings=variant_settings,
                        join_every_table=args.join_every_table,
                        isolate_key_table_join=args.isolate_key_table_join,
                        planner_collapse_limit=args.planner_collapse_limit,
                        fold_key_subqueries={None: False, "integer": True}.get(args.fold_key_subqueries, args.fold_key_subqueries),
                        population_form=args.population_form,
                        population_key_unique=args.population_key_unique,
                    )
                    logger.info(f"Populated query variants: {stats}")
                    population_failed = bool(stats.failed or stats.store_failed)
                else:
                    # Process each query-hash pair
                    for fragment_query, hash_value in query_hash_pairs:
                        if cache.exists(hash_value):
                            logger.debug(f"Query {hash_value} already in cache")
                            cache.set_query(hash_value, fragment_query)
                            continue

                        # Execute query and store results. An empty result is stored too: the variant has no
                        # rows, which restricts later queries to nothing. Execution errors raise instead.
                        # The text the variant runs in (--population-form); the hash and the stored text stay the variant's
                        result = set(
                            db_handler.execute(
                                to_population_form(
                                    fragment_query,
                                    args.partition_key,
                                    args.population_form,
                                    key_unique=args.population_key_unique,
                                    sql_dialect=sql_dialect_for_backend(args.db_backend),
                                )
                            )
                        )
                        if cache.set_cache(hash_value, result) and cache.set_query(hash_value, fragment_query):
                            logger.debug(f"Stored query {hash_value} with {len(result)} results")
                        else:
                            store_failures += 1
                            logger.error(f"Failed to store query {hash_value} with {len(result)} results")

                db_handler.close()
                cache.close()
                if population_failed:
                    # Same outcome as the plain loop, where a failing variant aborts with an error
                    logger.error(f"{stats.failed} variants failed to execute and {stats.store_failed} failed to store")
                    exit(1)
            if store_failures:
                logger.error(f"{store_failures} of {len(query_hash_pairs)} query variants could not be stored")
                exit(1)

        except Exception as e:
            logger.error(f"Error processing query: {str(e)}")
            exit(1)


if __name__ == "__main__":
    main()
