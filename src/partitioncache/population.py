"""
Cache population for the query variants of one query, restricted through the cache as a query is.

Variants are executed smallest first. Before a variant runs, the cache is looked up for it with the lookup functions
of a query (``get_partition_keys`` / ``get_partition_keys_lazy``): its sub-variants are generated with the settings the
variants were generated with, hashed, and the cached entries among them intersected. A sub-variant joins a subset of
the variant's tables and keeps a subset of its conditions (distance bounds possibly widened by ``bucket_steps``), so
its keys are a superset of the variant's keys, and so is the intersection. Restricted to it, the variant returns the
same keys as unrestricted. Self-joins need no special case: sub-variants are identified by hash, not by table names.
"""

import inspect
from collections.abc import Mapping
from dataclasses import dataclass
from logging import getLogger
from typing import Any, Literal

from partitioncache.apply_cache import (
    FLOAT_KEY_REFUSING_METHODS,
    ColumnResolver,
    _cache_datatype,
    _check_fold_key_subqueries,
    _check_isolate_key_table_join,
    _check_planner_collapse_limit,
    catalog_column_resolver,
    extend_query_with_partition_keys,
    extend_query_with_partition_keys_lazy,
    get_partition_keys,
    get_partition_keys_lazy,
)
from partitioncache.cache_handler.abstract import AbstractCacheHandler, AbstractCacheHandler_Lazy
from partitioncache.db_handler.abstract import AbstractDBHandler
from partitioncache.query_processor import (
    POPULATION_FORMS,
    generate_all_query_hash_pairs,
    order_variants_for_population,
    to_population_form,
    variant_key_alias,
)

logger = getLogger("PartitionCache")

EAGER_METHODS = ("IN", "VALUES", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN")
LAZY_METHODS = ("IN_SUBQUERY", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN")

# The defaults of generate_all_query_hash_pairs; those of get_partition_keys differ (min_component_size,
# keep_all_attributes), so a lookup that relied on them would generate other sub-variants than the variants
_GENERATION_DEFAULTS = {
    name: parameter.default
    for name, parameter in inspect.signature(generate_all_query_hash_pairs).parameters.items()
    if parameter.default is not inspect.Parameter.empty
}
# Shape only the decomposition of the original query: a variant is no larger than max_component_size, and it
# already selects the partition key. add_constraints adds conditions: the decomposition yields the variants with and
# without them, but looked up, the constrained "sub-variants" of an unconstrained variant are stricter than it, not
# relaxations. A constrained variant keeps its constraint as a condition, so its relaxations are still found.
_DECOMPOSITION_ONLY_SETTINGS = frozenset({"max_component_size", "warn_no_partition_key", "strip_select", "add_constraints"})
# Keys whose restriction is not a key list (spatial filter, widened grid cells); their variants run unrestricted
_KEY_LIST_LESS_SETTINGS = ("geometry_column", "grid_cell_size")


def lookup_settings(variant_settings: Mapping[str, Any] | None) -> dict[str, Any]:
    """The keyword arguments of get_partition_keys(_lazy) that generate a variant's sub-variants as its variants were generated.

    A lookup with other settings can generate sub-variants that are not relaxations of the variant: with
    skip_partition_key_joins=False, a variant of a key generated with True gets single-table variants of its other
    tables and variants with an added key join, and their cached entries can lack keys of the variant. The added
    conditions of add_constraints are left out for the same reason.

    Args:
        variant_settings: The keyword arguments of generate_all_query_hash_pairs the variants were generated with;
            missing ones take its defaults.

    Raises:
        TypeError: For a name generate_all_query_hash_pairs does not take.
        ValueError: For a spatial or grid key (geometry_column or grid_cell_size set).
    """
    settings = dict(variant_settings or {})
    unknown = sorted(set(settings) - set(_GENERATION_DEFAULTS))
    if unknown:
        raise TypeError(f"Not a setting of generate_all_query_hash_pairs: {unknown}")
    present = [name for name in _KEY_LIST_LESS_SETTINGS if settings.get(name) is not None]
    if present:
        raise ValueError(f"Variants generated with {present} are restricted with a spatial filter or widened cells, not by this lookup")
    merged = {**_GENERATION_DEFAULTS, **settings}
    return {name: value for name, value in merged.items() if name not in _DECOMPOSITION_ONLY_SETTINGS and name != "grid_cell_size"}


@dataclass
class Restriction:
    """The outcome of ``restrict_with_cache`` for one query variant."""

    query: str  # the query to execute: the restricted variant, or the variant itself
    restricted: bool = False
    empty: bool = False  # the eager intersection is empty: the variant has no rows
    generated: int = 0  # sub-variant hashes the lookup generated, the variant's own included
    hits: int = 0
    keys: int | None = None  # size of the eager intersection
    method: str | None = None
    # Why the variant is not restricted: no_relaxation, no_cached_relaxation, below_min_hits, over_key_limit, no_key_alias,
    # float_keys
    reason: str | None = None


def restrict_with_cache(
    query: str,
    cache_handler: AbstractCacheHandler,
    partition_key: str,
    variant_settings: Mapping[str, Any] | None = None,
    *,
    lazy: bool = False,
    method: str = "IN",
    max_restriction_keys: int | None = None,
    min_cache_hits: int = 1,
    sql_dialect: str = "postgres",
    join_every_table: bool = False,
    isolate_key_table_join: bool = False,
    planner_collapse_limit: int | None = None,
    fold_key_subqueries: bool | str = False,
    fold_column_resolver: ColumnResolver | None = None,
    execution_query: str | None = None,
) -> Restriction:
    """Restrict a query variant to the cached keys of its relaxations, with the lookup and extension functions of a query.

    The restricted variant returns the same keys as the variant, as long as every cached entry holds the keys of its
    query and ``variant_settings`` are those the variants were generated with (see ``lookup_settings``).
    For a key generated without partition key joins (skip_partition_key_joins), the tables of a variant are not all
    joined on the key; then the restriction goes on the table whose key the variant selects. Other keys are
    restricted as a query is (the p0 table, ``find_p0_alias``).

    Args:
        query: The query variant.
        cache_handler: The cache to look up; lazy needs an AbstractCacheHandler_Lazy.
        partition_key: The partition key the variant selects.
        variant_settings: The keyword arguments of generate_all_query_hash_pairs the variants were generated with.
        lazy: Restrict with a subquery on the cache (``get_partition_keys_lazy``) instead of the fetched keys.
        method: One of EAGER_METHODS, or with lazy one of LAZY_METHODS.
        max_restriction_keys: Do not restrict when the intersection has more keys. Lazy counts them with one extra
            query and needs a handler that can (``count_lazy_keys``, the PostgreSQL handlers); others restrict.
        min_cache_hits: Eager only: do not restrict with fewer cached relaxations.
        sql_dialect: Dialect of the database the variant runs on.
        join_every_table: JOIN methods only: join the key table to every table of the variant instead of its key
            table; refused (ValueError) unless every table is joined on the partition key.
        isolate_key_table_join: JOIN methods only: write the key table's side of the ON clause as ``COALESCE(k, k)``
            (see ``extend_query_with_partition_keys``); other methods raise ValueError.
        planner_collapse_limit: Script methods and PostgreSQL only: the script begins with SET LOCAL
            join_collapse_limit / from_collapse_limit = N.
        fold_key_subqueries: Key-table methods only: fold the variant's partition key subqueries into the key table
            (see ``extend_query_with_partition_keys``). The restricted variant returns the same keys either way.
        fold_column_resolver: Decides whether an unqualified column of such a subquery binds inside it (see
            ``catalog_column_resolver``); without it, such subqueries are not folded. pcache-monitor builds one per
            variant on the queried database; populate_query_variants builds one from its db_handler.
        execution_query: The text the variant is executed in, if it is not ``query`` itself, e.g. its EXISTS form
            (``to_population_form``). The lookup uses ``query``; the restriction goes on ``execution_query``, on the
            table whose key it selects, and an unrestricted outcome returns ``execution_query``. None: ``query``.

    Raises:
        ValueError: For an unknown method, a spatial or grid key, or join_every_table with
            another method, a key without partition key joins, or a variant whose tables are not all joined on it.
    """
    kwargs = lookup_settings(variant_settings)
    _check_fold_key_subqueries(fold_key_subqueries, method, sql_dialect)
    _check_isolate_key_table_join(isolate_key_table_join, method)
    if method not in (LAZY_METHODS if lazy else EAGER_METHODS):
        raise ValueError(f"Unknown {'lazy' if lazy else 'eager'} restriction method {method!r}")
    if join_every_table and kwargs["skip_partition_key_joins"]:
        raise ValueError("join_every_table needs every table joined on the partition key; variants without partition key joins are not")
    # The text that is restricted and executed; the lookup below stays on the variant itself
    target = query if execution_query is None else execution_query

    p0_alias = None
    if kwargs["skip_partition_key_joins"]:
        p0_alias = variant_key_alias(query, partition_key, sql_dialect)
        if p0_alias is None:
            return Restriction(target, reason="no_key_alias")
    elif target != query and not join_every_table:
        # Another form of the variant (its EXISTS form) has only the table whose key it selects outside a subquery;
        # every table of the variant is joined on the key with it, so restricting it is restricting the variant
        p0_alias = variant_key_alias(target, partition_key, sql_dialect)
        if p0_alias is None:
            return Restriction(target, reason="no_key_alias")

    if lazy:
        subquery, generated, hits = get_partition_keys_lazy(query=query, cache_handler=cache_handler, partition_key=partition_key, **kwargs)
        if hits == 0 or not subquery:
            return Restriction(target, generated=generated, hits=hits, reason=_miss(generated))
        if max_restriction_keys is not None:
            key_count = cache_handler.count_lazy_keys(subquery)  # type: ignore[attr-defined]
            if key_count is not None and key_count > max_restriction_keys:
                return Restriction(target, generated=generated, hits=hits, keys=key_count, reason="over_key_limit")
        restricted = extend_query_with_partition_keys_lazy(
            query=target,
            lazy_subquery=subquery,
            partition_key=partition_key,
            method=method,  # type: ignore[arg-type]
            p0_alias=p0_alias,
            analyze_tmp_table=True,
            sql_dialect=sql_dialect,
            join_every_table=join_every_table,
            isolate_key_table_join=isolate_key_table_join,
            planner_collapse_limit=planner_collapse_limit,
            fold_key_subqueries=fold_key_subqueries,
            fold_column_resolver=fold_column_resolver,
            partition_datatype=_cache_datatype(cache_handler, partition_key),
        )
        return Restriction(restricted, restricted=True, generated=generated, hits=hits, method=method)

    keys, generated, hits = get_partition_keys(query=query, cache_handler=cache_handler, partition_key=partition_key, **kwargs)
    if keys is None or hits == 0:
        return Restriction(target, generated=generated, hits=hits, reason=_miss(generated))
    if hits < min_cache_hits:
        return Restriction(target, generated=generated, hits=hits, keys=len(keys), reason="below_min_hits")
    if max_restriction_keys is not None and len(keys) > max_restriction_keys:
        # A restriction to most of the keys filters little and costs a long key list
        return Restriction(target, generated=generated, hits=hits, keys=len(keys), reason="over_key_limit")
    if method in FLOAT_KEY_REFUSING_METHODS and any(isinstance(k, float) for k in keys):
        # Typed as double precision, a VALUES list would silently miss a real (float4) column; IN and the key tables take the column's type
        logger.warning(f"{method} does not restrict float partition keys (a real column would match none); the variant runs unrestricted, use IN")
        return Restriction(target, generated=generated, hits=hits, keys=len(keys), reason="float_keys")
    restricted = extend_query_with_partition_keys(
        query=target,
        partition_keys=keys,
        partition_key=partition_key,
        method=method,  # type: ignore[arg-type]
        p0_alias=p0_alias,
        analyze_tmp_table=True,
        sql_dialect=sql_dialect,
        join_every_table=join_every_table,
        isolate_key_table_join=isolate_key_table_join,
        planner_collapse_limit=planner_collapse_limit,
        fold_key_subqueries=fold_key_subqueries,
        fold_column_resolver=fold_column_resolver,
    )
    return Restriction(restricted, restricted=True, empty=not keys, generated=generated, hits=hits, keys=len(keys), method=method)


def _miss(generated: int) -> str:
    # The lookup generates the variant's own hash too; it is not cached, or the variant would not run
    return "no_relaxation" if generated <= 1 else "no_cached_relaxation"


@dataclass
class RestrictionCounts:
    """Variants by the outcome of their restriction."""

    restricted: int = 0
    empty_without_execution: int = 0
    no_relaxation: int = 0  # the lookup generated no sub-variant besides the variant (a smallest variant)
    no_cached_relaxation: int = 0  # none of its sub-variants was cached
    below_min_hits: int = 0
    over_key_limit: int = 0
    no_key_alias: int = 0  # no key joins, and the variant selects no qualified key column
    float_keys: int = 0  # float keys with VALUES, whose double precision list cannot restrict them exactly
    lookup_failed: int = 0

    def count_unrestricted(self, reason: str) -> None:
        setattr(self, reason, getattr(self, reason) + 1)

    def unrestricted_warning(self) -> str | None:
        """A warning if variants had relaxation candidates but none was restricted, else None."""
        candidates = self.no_cached_relaxation + self.below_min_hits + self.over_key_limit + self.no_key_alias + self.float_keys + self.lookup_failed
        if self.restricted or self.empty_without_execution or not candidates:
            return None
        return (
            f"Restriction is on, but no variant was restricted: {self.no_cached_relaxation} found no cached relaxation, "
            f"{self.below_min_hits} too few, {self.over_key_limit} too many keys, {self.no_key_alias} no qualified key "
            f"column, {self.float_keys} float keys for a typed key list (use IN), {self.lookup_failed} lookups failed. "
            "Relaxations that failed, timed out or are still running are not cached; otherwise check that the lookup "
            "uses the settings the variants were generated with."
        )


@dataclass
class PopulationStats(RestrictionCounts):
    """Counts of what ``populate_query_variants`` did with the variants of one query."""

    executed: int = 0
    already_cached: int = 0
    failed: int = 0
    store_failed: int = 0


def populate_query_variants(
    query_hash_pairs: list[tuple[str, str]],
    partition_key: str,
    cache_handler: AbstractCacheHandler,
    db_handler: AbstractDBHandler,
    restrict: bool = True,
    max_restriction_keys: int | None = None,
    method: Literal["IN", "VALUES", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN", "IN_SUBQUERY"] = "IN",
    sql_dialect: str = "postgres",
    variant_settings: Mapping[str, Any] | None = None,
    lazy: bool = False,
    join_every_table: bool = False,
    isolate_key_table_join: bool = False,
    planner_collapse_limit: int | None = None,
    fold_key_subqueries: bool | str = False,
    population_form: str = "distinct",
    population_key_unique: bool = False,
) -> PopulationStats:
    """Execute and cache the variants of one query, smallest first, each restricted to the cached keys of its relaxations.

    Args:
        query_hash_pairs: (variant_query, hash) pairs of one query, as from ``generate_all_query_hash_pairs``.
        partition_key: The partition key column the variants select.
        cache_handler: Where the variant keys are stored and looked up. Variants already cached are not executed.
        db_handler: Executes the (restricted) variants and returns their partition keys. It must raise on errors:
            a failure reported as an empty result would be cached as "no rows" and, through the intersection,
            empty every variant it restricts (SQLiteDBHandler logs errors and returns []).
        restrict: Restrict each variant with the cache, see ``restrict_with_cache``.
        max_restriction_keys: Restrict only when the intersection has at most this many keys; a restriction to most
            of the keys filters little and costs a long key list. None means no limit. See ``restrict_with_cache``
            for lazy.
        method: How the keys are attached: IN, VALUES, TMP_TABLE_IN, TMP_TABLE_JOIN, UNLOGGED_TABLE_JOIN or
            UNLOGGED_TABLE_IN; with lazy IN_SUBQUERY or one of the table methods. An UNLOGGED_TABLE_* script drops its
            key table itself; db_handler must send it as one string (PostgresDBHandler.execute does).
        sql_dialect: Dialect of the database, used to render the restriction (e.g. "mysql").
        variant_settings: The keyword arguments of generate_all_query_hash_pairs the pairs were generated with,
            e.g. ``{"min_component_size": 1, "bucket_steps": 0}``. The lookup of each variant generates its
            sub-variants with them; missing ones take the defaults of generate_all_query_hash_pairs. With other
            settings than the pairs', the lookup finds fewer relaxations, and with another skip_partition_key_joins
            it can hit entries that are not relaxations.
        lazy: Restrict with a subquery on the cache instead of the fetched keys; needs an AbstractCacheHandler_Lazy
            whose cache the database can read.
        join_every_table: JOIN methods only: join the key table to every table of a variant instead of its key
            table; only for keys whose tables are all joined on the partition key (a variant whose tables are not
            is counted as a failed lookup and runs unrestricted).
        isolate_key_table_join: JOIN methods only: write the key table's side of the ON clause as ``COALESCE(k, k)``
            (see ``extend_query_with_partition_keys``); other methods raise ValueError.
        planner_collapse_limit: Script methods and PostgreSQL only: restricted variants begin with SET LOCAL
            join_collapse_limit / from_collapse_limit = N. None (default) is off.
        fold_key_subqueries: Key-table methods only: fold each variant's partition key subqueries into its key table,
            see ``extend_query_with_partition_keys``. The stored keys are the same either way. Unqualified columns of
            such subqueries are resolved through the catalog of ``db_handler`` (``catalog_column_resolver``).
        population_form: ``"distinct"`` (default) executes each variant as it is. ``"exists"`` executes a variant
            that selects the key of its partition-join table in its EXISTS form (``to_population_form``), PostgreSQL
            only; the hash, the lookup and the stored query text stay those of the variant, and a restriction goes on
            the partition-join table.
        population_key_unique: ``"exists"`` only: the partition-join table holds each key once, so the EXISTS form
            drops its outer DISTINCT.

    Returns:
        PopulationStats. An empty eager intersection means the variant has no rows; it is stored as an empty set
        without being executed. A warning is logged if variants had relaxations but none was restricted.
    """
    if population_form not in POPULATION_FORMS:
        raise ValueError(f"Unknown population form {population_form!r}, expected one of {POPULATION_FORMS}")
    if population_key_unique and population_form != "exists":
        raise ValueError("population_key_unique applies to population_form='exists'")
    if population_form == "exists" and sql_dialect != "postgres":
        logger.warning(f"population_form='exists' is for PostgreSQL; the variants run as they are on {sql_dialect}")
    key_list_less = [name for name in _KEY_LIST_LESS_SETTINGS if (variant_settings or {}).get(name) is not None]
    if restrict and key_list_less:
        logger.warning(f"Variants generated with {key_list_less} are populated unrestricted: their restriction is not a key list")
        restrict = False
    if restrict:
        lookup_settings(variant_settings)  # raises for unknown settings
        if method not in (LAZY_METHODS if lazy else EAGER_METHODS):
            raise ValueError(f"Unknown {'lazy' if lazy else 'eager'} restriction method {method!r}")
        if lazy and not isinstance(cache_handler, AbstractCacheHandler_Lazy):
            raise ValueError("lazy restriction needs a cache handler with lazy intersection")
        _check_planner_collapse_limit(planner_collapse_limit, method, sql_dialect)
        _check_fold_key_subqueries(fold_key_subqueries, method, sql_dialect)
        if join_every_table and lookup_settings(variant_settings)["skip_partition_key_joins"]:
            raise ValueError("join_every_table needs every table joined on the partition key; variants without partition key joins are not")
    # One resolver for the run, on the connection that executes the variants (its catalog, search_path, temporary tables)
    fold_column_resolver = catalog_column_resolver(db_handler.execute, sql_dialect) if restrict and fold_key_subqueries else None

    stats = PopulationStats()
    for variant, variant_hash in order_variants_for_population(query_hash_pairs):
        if cache_handler.exists(variant_hash, partition_key):
            stats.already_cached += 1
            cache_handler.set_query(variant_hash, variant, partition_key)  # keep the query text current
            continue

        # The text the variant runs in; its hash, lookup and stored text stay the variant's
        to_execute = to_population_form(variant, partition_key, population_form, key_unique=population_key_unique, sql_dialect=sql_dialect)
        if restrict:
            try:
                restriction = restrict_with_cache(
                    variant,
                    cache_handler,
                    partition_key,
                    variant_settings,
                    lazy=lazy,
                    method=method,
                    max_restriction_keys=max_restriction_keys,
                    sql_dialect=sql_dialect,
                    join_every_table=join_every_table,
                    isolate_key_table_join=isolate_key_table_join,
                    planner_collapse_limit=planner_collapse_limit,
                    fold_key_subqueries=fold_key_subqueries,
                    fold_column_resolver=fold_column_resolver,
                    execution_query=None if to_execute == variant else to_execute,
                )
            except Exception as e:
                logger.warning(f"Cache lookup failed for variant {variant_hash}, it runs unrestricted: {e}")
                stats.lookup_failed += 1
            else:
                if restriction.empty:
                    if not cache_handler.set_entry(variant_hash, set(), variant, partition_key, force_update=True):
                        logger.warning(f"Failed to store the empty result of variant {variant_hash}")
                        stats.store_failed += 1
                    stats.empty_without_execution += 1
                    continue
                if restriction.restricted:
                    to_execute = restriction.query
                    stats.restricted += 1
                else:
                    stats.count_unrestricted(restriction.reason or "no_relaxation")

        try:
            result = set(db_handler.execute(to_execute))
        except Exception as e:
            logger.warning(f"Failed to execute variant {variant_hash}: {e}")
            stats.failed += 1
            # The DB handlers commit after each query but do not roll back on errors; without this an
            # aborted PostgreSQL transaction would make every following variant fail as well
            connection = getattr(db_handler, "conn", None)
            if connection is not None:
                connection.rollback()
            continue
        if not cache_handler.set_entry(variant_hash, result, variant, partition_key, force_update=True):
            logger.warning(f"Failed to store the result of variant {variant_hash}")
            stats.store_failed += 1
        stats.executed += 1

    warning = stats.unrestricted_warning() if restrict else None
    if warning is not None:
        logger.warning(warning)
    return stats
