"""population_form="exists": a variant that selects the key of its partition-join table runs in an EXISTS form.

The hash, the lookup, the queued and the stored query text stay those of the variant, and the default "distinct"
executes exactly what 1.1.4 executed. The PostgreSQL tests run with PARTITIONCACHE_TEST_PG_HOST/PORT/USER/PASSWORD/DB.
"""

import hashlib
import logging
import os
import re
import sys
import uuid
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy
from partitioncache.db_handler.duckdb import DuckDBHandler
from partitioncache.population import populate_query_variants, restrict_with_cache
from partitioncache.query_processor import generate_all_query_hash_pairs, hash_query, to_population_form

KEY = "region_id"
HUB = (
    "SELECT r.region_id FROM region_list AS r, pois AS a, pois AS b WHERE a.region_id = r.region_id AND b.region_id = r.region_id "
    "AND a.kind = 'cafe' AND b.kind = 'bakery' AND (a.x - b.x) * (a.x - b.x) <= 9"
)
NO_HUB = "SELECT a.region_id FROM pois AS a, pois AS b WHERE a.region_id = b.region_id AND a.kind = 'cafe' AND b.kind = 'shop' AND a.x < b.x"
HUB_KEY_SUBQUERY = HUB + " AND r.region_id IN (SELECT p.region_id FROM pois AS p WHERE p.kind = 'shop' AND p.x > 50)"
QUERIES = {"hub": (HUB, "region_list"), "no_hub": (NO_HUB, None), "hub_key_subquery": (HUB_KEY_SUBQUERY, "region_list")}

# --- the text of a variant ------------------------------------------------------------------------------------------

TWO_TABLES = (
    "SELECT DISTINCT p1.region_id FROM pois AS t1, pois AS t2, region_list AS p1 WHERE (t1.x - t2.x) * (t1.x - t2.x) <= 4 "
    "AND p1.region_id = t1.region_id AND p1.region_id = t2.region_id AND t1.kind = 'cafe' AND t2.kind = 'bakery'"
)
ONE_TABLE_NO_CONDITION = "SELECT DISTINCT p1.region_id FROM pois AS t1, region_list AS p1 WHERE p1.region_id = t1.region_id"


@pytest.mark.parametrize(
    "variant,key_unique,expected",
    [
        (
            TWO_TABLES,
            False,
            "SELECT DISTINCT p1.region_id FROM region_list AS p1 WHERE EXISTS(SELECT 1 FROM pois AS t1, pois AS t2 WHERE "
            "(t1.x - t2.x) * (t1.x - t2.x) <= 4 AND p1.region_id = t1.region_id AND p1.region_id = t2.region_id AND t1.kind = 'cafe' "
            "AND t2.kind = 'bakery')",
        ),
        (
            TWO_TABLES,
            True,
            "SELECT p1.region_id FROM region_list AS p1 WHERE EXISTS(SELECT 1 FROM pois AS t1, pois AS t2 WHERE "
            "(t1.x - t2.x) * (t1.x - t2.x) <= 4 AND p1.region_id = t1.region_id AND p1.region_id = t2.region_id AND t1.kind = 'cafe' "
            "AND t2.kind = 'bakery')",
        ),
        (
            ONE_TABLE_NO_CONDITION,
            False,
            "SELECT DISTINCT p1.region_id FROM region_list AS p1 WHERE EXISTS(SELECT 1 FROM pois AS t1 WHERE p1.region_id = t1.region_id)",
        ),
        (
            'SELECT DISTINCT p1."Region Id" FROM "Points" AS t1, "Region List" AS p1 WHERE p1."Region Id" = t1."Region Id" AND t1."Kind" = \'a\'',
            False,
            'SELECT DISTINCT p1."Region Id" FROM "Region List" AS p1 WHERE EXISTS(SELECT 1 FROM "Points" AS t1 WHERE '
            'p1."Region Id" = t1."Region Id" AND t1."Kind" = \'a\')',
        ),
    ],
    ids=["two_tables", "two_tables_key_unique", "one_table", "quoted"],
)
def test_exists_form(variant, key_unique, expected):
    key = "Region Id" if '"Region Id"' in variant else KEY
    assert to_population_form(variant, key, "exists", key_unique=key_unique) == expected
    # The default, and every other dialect, execute the variant as it is
    assert to_population_form(variant, key) == variant
    assert to_population_form(variant, key, "exists", sql_dialect="duckdb") == variant


def _grid_variant() -> str:
    from partitioncache.spatial_grid import cell_projection_sql

    return cell_projection_sql("SELECT DISTINCT p1.geom FROM pois AS t1, region_list AS p1 WHERE ST_DWithin(p1.geom, t1.geom, 5)", "geom", 100.0, "cell")


@pytest.mark.parametrize(
    "variant,key",
    [
        ("SELECT DISTINCT t1.region_id FROM pois AS t1, pois AS t2 WHERE t1.region_id = t2.region_id AND t2.kind = 'shop'", KEY),  # no hub
        ("SELECT DISTINCT p1.region_id FROM region_list AS p1 WHERE p1.size > 1", KEY),  # the hub alone
        (ONE_TABLE_NO_CONDITION + " AND p1.region_id IN (SELECT s.region_id FROM region_stats AS s WHERE s.stat_key = 3)", KEY),
        (ONE_TABLE_NO_CONDITION + " AND p1.region_id = ANY (SELECT s.region_id FROM region_stats AS s)", KEY),
        (ONE_TABLE_NO_CONDITION + " AND t1.region_id IN (SELECT s.region_id FROM region_stats AS s)", KEY),
        ("SELECT DISTINCT p1.geom FROM pois AS t1, region_list AS p1 WHERE ST_DWithin(p1.geom, t1.geom, 5)", "spatial_key"),  # geometry
        (_grid_variant(), "cell"),  # grid cells
        ("SELECT p1.region_id FROM pois AS t1, region_list AS p1 WHERE p1.region_id = t1.region_id", KEY),  # no DISTINCT
        ("SELECT DISTINCT p1.region_id FROM pois AS t1 JOIN region_list AS p1 ON p1.region_id = t1.region_id", KEY),
        ("SELECT DISTINCT p1.region_id FROM pois AS t1 CROSS JOIN region_list AS p1 WHERE p1.region_id = t1.region_id", KEY),
        (ONE_TABLE_NO_CONDITION + " GROUP BY p1.region_id", KEY),
        (ONE_TABLE_NO_CONDITION + " LIMIT 5", KEY),
        ("WITH w AS (SELECT 1 AS x) " + ONE_TABLE_NO_CONDITION, KEY),
        (ONE_TABLE_NO_CONDITION + " UNION SELECT DISTINCT p1.region_id FROM region_list AS p1", KEY),
        ("CREATE TEMPORARY TABLE k AS SELECT 1 AS region_id; " + ONE_TABLE_NO_CONDITION, KEY),  # a script
        ("SELECT DISTINCT p1.region_id, t1.kind FROM pois AS t1, region_list AS p1 WHERE p1.region_id = t1.region_id", KEY),
        ("SELECT DISTINCT p1.region_id FROM (SELECT * FROM pois) AS t1, region_list AS p1 WHERE p1.region_id = t1.region_id", KEY),
        ("this is not sql (", KEY),
    ],
    ids=[
        "no_hub", "hub_alone", "key_subquery_in", "key_subquery_any", "key_subquery_on_other_table", "geometry", "grid", "no_distinct",
        "explicit_join", "cross_join", "group_by", "limit", "with", "union", "script", "two_columns", "derived_table", "unparsable",
    ],
)
def test_unchanged(variant, key):
    assert to_population_form(variant, key, "exists") == variant


def test_unknown_form():
    with pytest.raises(ValueError, match="Unknown population form"):
        to_population_form(TWO_TABLES, KEY, "semi")


def test_generated_variants():
    """Of the variants of a query with a partition-join table, all but those with a key subquery take the EXISTS form."""
    for name, (query, hub) in QUERIES.items():
        for variant, _ in generate_all_query_hash_pairs(query, KEY, **_settings(hub)):
            form = to_population_form(variant, KEY, "exists")
            has_hub_and_another_table = " AS p1" in variant and " AS t1" in variant
            assert (form != variant) == (has_hub_and_another_table and " IN (SELECT" not in variant), (name, variant)


# --- population on an in-memory DuckDB ------------------------------------------------------------------------------


class FakeCache:
    """The handler methods populate_query_variants and its lookup use, backed by a dict."""

    def __init__(self):
        self.entries: dict[str, set] = {}
        self.queries: dict[str, str] = {}

    def exists(self, key, partition_key="partition_key"):
        return key in self.entries

    def get_intersected(self, keys, partition_key="partition_key"):
        present = [self.entries[k] for k in keys if k in self.entries]
        if not present:
            return None, 0
        return set.intersection(*present), len(present)

    def set_query(self, key, query_text, partition_key="partition_key"):
        self.queries[key] = query_text
        return True

    def set_entry(self, key, partition_key_identifiers, query_text, partition_key="partition_key", force_update=False):
        self.entries[key] = set(partition_key_identifiers)
        self.queries[key] = query_text
        return True


class RecordingDB(DuckDBHandler):
    """A list table of 40 keys, of which 30 have points; records what it executes."""

    def __init__(self):
        super().__init__(":memory:")
        self.executed: list[str] = []
        self.conn.execute("CREATE TABLE region_list (region_id INTEGER)")
        self.conn.execute("INSERT INTO region_list SELECT range FROM range(1, 41)")
        self.conn.execute("CREATE TABLE pois (region_id INTEGER, kind VARCHAR, x DOUBLE)")
        self.conn.execute(
            "INSERT INTO pois SELECT r, k, ((r * 37 + i * 11) % 100)::DOUBLE "
            "FROM range(1, 31) AS t(r), (VALUES ('cafe'), ('bakery'), ('shop')) AS s(k), range(0, 3) AS u(i)"
        )

    def execute(self, query):
        self.executed.append(query)
        return super().execute(query)


def _settings(partition_join_table):
    return {"min_component_size": 1, "follow_graph": True, "keep_all_attributes": True, "partition_join_table": partition_join_table}


def _pairs(query, partition_join_table):
    return generate_all_query_hash_pairs(query, KEY, **_settings(partition_join_table))


def _record(**population_kwargs) -> list[str]:
    """Executed statements and stored entries of each query, unrestricted and restricted (IN), plus lazy restrictions."""
    lines = []
    for name, (query, hub) in QUERIES.items():
        for restrict in (False, True):
            cache, db = FakeCache(), RecordingDB()
            populate_query_variants(_pairs(query, hub), KEY, cache, db, restrict=restrict, variant_settings=_settings(hub), **population_kwargs)
            lines.append(f"== {name} restrict={restrict}")
            lines += [re.sub(r"\s+", " ", statement) for statement in db.executed]
            lines += [f"{h} {cache.queries[h]} {sorted(cache.entries[h])}" for h in sorted(cache.entries)]
        lazy = Mock(spec=AbstractCacheHandler_Lazy)
        lazy.get_intersected_lazy.return_value = ("SELECT region_id FROM cached_keys", 2)
        lazy.get_datatype.return_value = "integer"
        for variant, _ in sorted(_pairs(query, hub)):
            lines.append(restrict_with_cache(variant, lazy, KEY, _settings(hub), lazy=True, method="IN_SUBQUERY").query)
    return lines


# Recorded with the same scenario from 1.1.4 (3955f57): 86 lines
V1_1_4_DIGEST = "7e6bffe8cb5c49165b0a767654ebc5827ee38853"


@pytest.mark.parametrize("population_kwargs", [{}, {"population_form": "distinct"}], ids=["default", "distinct"])
def test_default_executes_what_1_1_4_executed(population_kwargs):
    lines = _record(**population_kwargs)
    assert len(lines) == 86
    assert hashlib.sha1("\n".join(lines).encode()).hexdigest() == V1_1_4_DIGEST


def _populate(query, hub, restrict, **population_kwargs):
    cache, db = FakeCache(), RecordingDB()
    populate_query_variants(_pairs(query, hub), KEY, cache, db, restrict=restrict, variant_settings=_settings(hub), **population_kwargs)
    return cache, db


@pytest.mark.parametrize("restrict", [False, True], ids=["unrestricted", "restricted"])
@pytest.mark.parametrize("key_unique", [False, True], ids=["distinct", "key_unique"])
@pytest.mark.parametrize("name", list(QUERIES))
def test_exists_form_stores_the_keys_hashes_and_texts_of_the_variants(name, key_unique, restrict):
    query, hub = QUERIES[name]
    plain, _ = _populate(query, hub, restrict)
    exists, db = _populate(query, hub, restrict, population_form="exists", population_key_unique=key_unique)

    assert exists.entries == plain.entries  # the same keys under the same hashes
    assert exists.queries == plain.queries  # the stored text is the variant's
    assert all(h == hash_query(text) for h, text in exists.queries.items())
    variants = [v for v, _ in _pairs(query, hub)]
    expected = {to_population_form(v, KEY, "exists", key_unique=key_unique) for v in variants} - set(variants)
    executed_exists = {s for s in db.executed if "EXISTS(" in s}
    assert bool(expected) == (name != "no_hub")  # only the queries with a partition-join table have EXISTS forms
    if not restrict:
        assert executed_exists == expected
    else:
        assert bool(executed_exists) == bool(expected)
    assert all(s.startswith("SELECT p1." if key_unique else "SELECT DISTINCT p1.") for s in executed_exists)
    assert not any("IN (SELECT" in s for s in executed_exists)  # a variant with a key subquery runs as it is


def test_restriction_goes_on_the_partition_join_table_of_the_exists_form():
    _, db = _populate(HUB, "region_list", restrict=True, population_form="exists")
    restricted = [s for s in db.executed if "EXISTS(" in s and ") AND p1.region_id IN (" in s]
    assert restricted, db.executed


def _variant_with_cached_relaxations():
    """The largest variant of the hub query, with every other variant cached."""
    cache, _ = _populate(HUB, "region_list", restrict=False)
    variant = max((v for v, _ in _pairs(HUB, "region_list")), key=len)
    del cache.entries[hash_query(variant)]
    return cache, variant


@pytest.mark.parametrize("method", ["IN", "VALUES", "TMP_TABLE_IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_IN", "UNLOGGED_TABLE_JOIN"])
def test_eager_restriction_of_the_exists_form(method):
    cache, variant = _variant_with_cached_relaxations()
    execution = to_population_form(variant, KEY, "exists")
    restriction = restrict_with_cache(variant, cache, KEY, _settings("region_list"), method=method, execution_query=execution)
    assert restriction.restricted
    statement = restriction.query.split(";")[-2 if method.startswith("UNLOGGED") else -1]
    assert "EXISTS(SELECT 1 FROM pois AS t1, pois AS t2" in statement
    if method.endswith("JOIN"):
        assert "FROM region_list AS p1 INNER JOIN " in statement and "AS tmp_p1 ON " in statement
    else:
        assert ") AND p1.region_id IN (" in statement
    # The lookup is the variant's: the restriction of the DISTINCT text has the same keys
    plain = restrict_with_cache(variant, cache, KEY, _settings("region_list"), method=method)
    assert plain.keys == restriction.keys and plain.hits == restriction.hits


def test_lazy_restriction_of_the_exists_form_has_the_keys_of_the_variant():
    cache, variant = _variant_with_cached_relaxations()
    lazy = Mock(spec=AbstractCacheHandler_Lazy)
    lazy.get_intersected_lazy.return_value = ("SELECT region_id FROM cached_keys", 2)
    lazy.get_datatype.return_value = "integer"
    plain = restrict_with_cache(variant, lazy, KEY, _settings("region_list"), lazy=True, method="IN_SUBQUERY")
    lookups = list(lazy.get_intersected_lazy.call_args_list)
    lazy.get_intersected_lazy.reset_mock()
    execution = to_population_form(variant, KEY, "exists")
    restriction = restrict_with_cache(variant, lazy, KEY, _settings("region_list"), lazy=True, method="IN_SUBQUERY", execution_query=execution)
    assert restriction.restricted and ") AND p1.region_id IN (SELECT region_id FROM cached_keys)" in restriction.query
    # The lookup is the variant's, not its EXISTS form's
    assert lazy.get_intersected_lazy.call_args_list == lookups

    db = RecordingDB()
    db.conn.execute("CREATE TABLE cached_keys AS SELECT range AS region_id FROM range(1, 41) WHERE range % 2 = 0")
    assert sorted(db.execute(restriction.query)) == sorted(db.execute(plain.query))


def test_unrestricted_outcomes_return_the_execution_text():
    cache = FakeCache()  # nothing cached: no relaxation is found
    variant = max((v for v, _ in _pairs(HUB, "region_list")), key=len)
    execution = to_population_form(variant, KEY, "exists")
    restriction = restrict_with_cache(variant, cache, KEY, _settings("region_list"), execution_query=execution)
    assert not restriction.restricted and restriction.query == execution


def test_join_every_table_with_the_exists_form():
    cache, variant = _variant_with_cached_relaxations()
    execution = to_population_form(variant, KEY, "exists")
    restriction = restrict_with_cache(variant, cache, KEY, _settings("region_list"), method="TMP_TABLE_JOIN", join_every_table=True, execution_query=execution)
    assert restriction.restricted and "AS tmp_p1 ON " in restriction.query and "EXISTS(" in restriction.query


def test_population_form_is_checked():
    cache, db = FakeCache(), RecordingDB()
    pairs = _pairs(HUB, "region_list")
    with pytest.raises(ValueError, match="Unknown population form"):
        populate_query_variants(pairs, KEY, cache, db, population_form="semi")
    with pytest.raises(ValueError, match="population_key_unique applies to population_form='exists'"):
        populate_query_variants(pairs, KEY, cache, db, population_key_unique=True)


def test_other_dialects_run_the_variants_as_they_are(caplog):
    cache, db = FakeCache(), RecordingDB()
    pairs = _pairs(HUB, "region_list")
    populate_query_variants(pairs, KEY, cache, db, restrict=False, sql_dialect="duckdb", population_form="exists")
    assert not any("EXISTS(" in s for s in db.executed)
    assert "population_form='exists' is for PostgreSQL" in caplog.text


# --- the command line -----------------------------------------------------------------------------------------------


def _monitor_args(**overrides):
    args = SimpleNamespace(population_form="distinct", population_key_unique=False, enable_duckdb_acceleration=False, db_backend="postgresql")
    for name, value in overrides.items():
        setattr(args, name, value)
    return args


def _startup_args(**overrides):
    values = {
        "enable_cache_optimization": True,
        "disable_cache_optimization": False,
        "cache_optimization_method": "IN",
        "min_cache_hits": 1,
        "max_restriction_keys": None,
        "prefer_lazy_optimization": False,
        "planner_collapse_limit": None,
        "join_every_table": False,
        "isolate_key_table_join": False,
        "skip_partition_key_joins": [],
        "population_form": "distinct",
        "population_key_unique": False,
        "enable_duckdb_acceleration": False,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _startup_log(caplog, **overrides) -> list[str]:
    from partitioncache.cli import monitor_cache_queue as monitor

    caplog.clear()
    with patch.object(monitor, "variant_settings", return_value={"min_component_size": 1}), caplog.at_level(logging.INFO, logger="PartitionCache"):
        monitor._log_execution_settings(_startup_args(**overrides))
    return [record.getMessage() for record in caplog.records]


def test_monitor_startup_log_keeps_the_variant_settings_under_cache_optimization(caplog):
    settings_line = "  - Variant settings of decomposition and lookup: {'min_component_size': 1, 'skip_partition_key_joins': 'for [] and geometry keys'}"
    default = _startup_log(caplog)
    assert default[0] == "- Cache optimization ENABLED:"
    assert default[-1] == settings_line
    assert not any("Population form" in line for line in default)

    exists_without_optimization = _startup_log(caplog, enable_cache_optimization=False, population_form="exists")
    assert exists_without_optimization == ["- Population form: exists"]

    both = _startup_log(caplog, population_form="exists", population_key_unique=True)
    assert both[-2:] == [settings_line, "- Population form: exists, without the outer DISTINCT (--population-key-unique)"]


def test_monitor_population_text():
    from partitioncache.cli.monitor_cache_queue import _population_text

    assert _population_text(TWO_TABLES, KEY, _monitor_args()) == TWO_TABLES
    assert _population_text(TWO_TABLES, KEY, _monitor_args(population_form="exists")) == to_population_form(TWO_TABLES, KEY, "exists")
    assert _population_text(TWO_TABLES, KEY, _monitor_args(population_form="exists", population_key_unique=True)).startswith("SELECT p1.")
    # With DuckDB acceleration, and on another database, a fragment runs as it is
    assert _population_text(TWO_TABLES, KEY, _monitor_args(population_form="exists", enable_duckdb_acceleration=True)) == TWO_TABLES
    assert _population_text(TWO_TABLES, KEY, _monitor_args(population_form="exists", db_backend="sqlite")) == TWO_TABLES


@patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
@patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
def test_monitor_stores_the_fragment_text_and_runs_its_exists_form(mock_get_db, mock_get_cache):
    import partitioncache.cli.monitor_cache_queue as monitor

    args = Mock()
    args.population_form, args.population_key_unique, args.enable_duckdb_acceleration = "exists", False, False
    args.enable_cache_optimization, args.disable_cache_optimization = False, True
    args.db_backend, args.db_name, args.long_running_query_timeout = "postgresql", "data", "0"
    args.force_recalculate, args.disable_lazy_insertion, args.limit, args.bitsize = False, False, None, None
    args.grid_cell_size, args.cache_backend = None, "postgresql_array"
    cache = Mock(spec=["set_cache_lazy", "set_entry_lazy", "register_partition_key", "get_datatype", "close"])
    cache.pg_conn = SimpleNamespace(info=SimpleNamespace(host="localhost", port=5432, dbname="data"))
    cache.set_entry_lazy.return_value = True
    mock_get_cache.return_value = cache
    original = getattr(monitor, "args", None)
    monitor.args = args
    try:
        with patch.dict(os.environ, {"DB_HOST": "localhost", "DB_PORT": "5432"}):
            assert monitor.run_and_store_query(TWO_TABLES, "h", KEY, "integer") is True
    finally:
        if original is not None:
            monitor.args = original
        else:
            delattr(monitor, "args")
    cache.set_entry_lazy.assert_called_once_with("h", to_population_form(TWO_TABLES, KEY, "exists"), TWO_TABLES, KEY)


def test_monitor_apply_cache_optimization_restricts_the_execution_text():
    from partitioncache.cache_handler.abstract import AbstractCacheHandler
    from partitioncache.cli.monitor_cache_queue import apply_cache_optimization

    cache, variant = _variant_with_cached_relaxations()
    handler = Mock(spec=AbstractCacheHandler)
    handler.get_intersected.side_effect = cache.get_intersected
    args = Mock()
    args.enable_cache_optimization, args.disable_cache_optimization, args.prefer_lazy_optimization = True, False, False
    args.max_restriction_keys, args.min_cache_hits, args.db_backend = None, 1, "postgresql"
    args.cache_optimization_method, args.join_every_table, args.isolate_key_table_join = "IN", False, False
    args.planner_collapse_limit, args.fold_key_subqueries = None, None
    args.min_component_size, args.follow_graph, args.no_auto_detect_partition_join = 1, True, False
    args.max_component_size, args.partition_join_table, args.bucket_steps = None, "region_list", 1.0
    args.skip_partition_key_joins, args.max_conditions_removed, args.grid_cell_size = [], None, None
    execution = to_population_form(variant, KEY, "exists")

    restricted, applied, _ = apply_cache_optimization(variant, "h", KEY, "integer", handler, args, execution_query=execution)
    assert applied and "EXISTS(" in restricted and ") AND p1.region_id IN (" in restricted
    args.disable_cache_optimization = True
    assert apply_cache_optimization(variant, "h", KEY, "integer", handler, args, execution_query=execution) == (execution, False, {"total_hashes": 0, "cache_hits": 0, "method_used": None})


@pytest.mark.parametrize("cli", ["monitor", "add"])
def test_cli_options(cli, monkeypatch, capsys):
    import argparse

    from partitioncache.cli.common_args import add_population_form_args, check_population_form_args

    def parse(*argv):
        parser = argparse.ArgumentParser(prog=cli)
        add_population_form_args(parser)
        args = parser.parse_args(list(argv))
        check_population_form_args(parser, args)
        return args

    monkeypatch.delenv("PARTITION_CACHE_POPULATION_FORM", raising=False)
    assert (parse().population_form, parse().population_key_unique) == ("distinct", False)
    assert parse("--population-form", "exists", "--population-key-unique").population_key_unique is True
    with pytest.raises(SystemExit):
        parse("--population-key-unique")
    assert "--population-key-unique needs --population-form exists" in capsys.readouterr().err
    monkeypatch.setenv("PARTITION_CACHE_POPULATION_FORM", "exists")
    assert parse().population_form == "exists"
    monkeypatch.setenv("PARTITION_CACHE_POPULATION_FORM", "semi")
    with pytest.raises(SystemExit):
        parse()
    assert "must be one of distinct, exists" in capsys.readouterr().err


def test_pcache_add_direct_runs_the_exists_form_and_stores_the_variants(tmp_path, monkeypatch):
    pytest.importorskip("rocksdict")
    from partitioncache.cache_handler import get_cache_handler
    from partitioncache.cli import add_to_cache

    monkeypatch.setenv("CACHE_BACKEND", "rocksdict")
    monkeypatch.setenv("ROCKSDB_DICT_PATH", str(tmp_path / "cache"))
    for name, value in {"DB_HOST": "localhost", "DB_PORT": "5432", "DB_USER": "u", "DB_PASSWORD": "p", "DB_NAME": "data"}.items():
        monkeypatch.setenv(name, value)
    env_file = tmp_path / "empty.env"
    env_file.write_text("")
    db = RecordingDB()
    db.close = lambda: None  # read below
    argv = [
        "pcache-add", "--direct", "--query", HUB, "--partition-key", KEY, "--partition-datatype", "integer", "--db-backend", "postgresql",
        "--env-file", str(env_file), "--min-component-size", "1", "--partition-join-table", "region_list", "--population-form", "exists",
    ]
    with patch.object(sys, "argv", argv), patch.object(add_to_cache, "get_db_handler", return_value=db):
        try:
            add_to_cache.main()
        except SystemExit as e:
            assert e.code in (None, 0)

    assert any("EXISTS(" in s for s in db.executed)
    cache = get_cache_handler("rocksdict", singleton=False)
    try:
        variants = dict(_pairs(HUB, "region_list"))
        for variant, variant_hash in variants.items():
            assert cache.get_query(variant_hash, KEY) == variant
        plain = _populate(HUB, "region_list", restrict=False)[0]
        assert {h: set(cache.get(h, KEY)) for h in plain.entries} == plain.entries
    finally:
        cache.close()


# --- PostgreSQL -----------------------------------------------------------------------------------------------------


def _pg_params() -> dict:
    if not os.getenv("PARTITIONCACHE_TEST_PG_HOST"):
        pytest.skip("PARTITIONCACHE_TEST_PG_HOST not set")
    return {
        "host": os.getenv("PARTITIONCACHE_TEST_PG_HOST", ""),
        "port": int(os.getenv("PARTITIONCACHE_TEST_PG_PORT", "5432")),
        "user": os.getenv("PARTITIONCACHE_TEST_PG_USER", "postgres"),
        "password": os.getenv("PARTITIONCACHE_TEST_PG_PASSWORD", ""),
        "dbname": os.getenv("PARTITIONCACHE_TEST_PG_DB", "postgres"),
    }


@pytest.fixture
def pg_data():
    """region_list (40 unique keys) and pois (points for 30 of them) under fresh names, dropped afterwards."""
    import psycopg

    suffix = uuid.uuid4().hex[:8]
    names = {"region_list": f"pf_list_{suffix}", "pois": f"pf_pois_{suffix}"}
    with psycopg.connect(**_pg_params(), autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {names['region_list']} (region_id integer PRIMARY KEY)")
        conn.execute(f"INSERT INTO {names['region_list']} SELECT g FROM generate_series(1, 40) g")
        conn.execute(f"CREATE TABLE {names['pois']} (region_id integer, kind text, x double precision)")
        conn.execute(
            f"INSERT INTO {names['pois']} SELECT r, k, ((r * 37 + i * 11) % 100)::double precision "
            "FROM generate_series(1, 30) r, (VALUES ('cafe'), ('bakery'), ('shop')) s(k), generate_series(0, 2) i"
        )
        conn.execute(f"ANALYZE {names['region_list']}")
        conn.execute(f"ANALYZE {names['pois']}")
    yield names
    with psycopg.connect(**_pg_params(), autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {names['region_list']}, {names['pois']}")


def _on_pg(text: str, names: dict) -> str:
    return text.replace("region_list", names["region_list"]).replace("pois", names["pois"])


def _pg_db():
    from partitioncache.db_handler.postgres import PostgresDBHandler

    p = _pg_params()
    return PostgresDBHandler(host=p["host"], port=p["port"], user=p["user"], password=p["password"], dbname=p["dbname"])


@pytest.mark.parametrize("name", list(QUERIES))
def test_population_on_postgresql_stores_the_same_keys_in_both_forms(pg_data, name):
    query, hub = QUERIES[name]
    query, hub = _on_pg(query, pg_data), hub and pg_data["region_list"]
    pairs = generate_all_query_hash_pairs(query, KEY, **_settings(hub))
    results = {}
    for form, key_unique in (("distinct", False), ("exists", False), ("exists", True)):
        for restrict in (False, True):
            cache, db = FakeCache(), _pg_db()
            try:
                stats = populate_query_variants(
                    pairs, KEY, cache, db, restrict=restrict, variant_settings=_settings(hub), population_form=form, population_key_unique=key_unique
                )
            finally:
                db.close()
            assert stats.failed == 0
            results[(form, key_unique, restrict)] = (cache.entries, cache.queries)
    reference = results[("distinct", False, False)]
    assert all(result == reference for result in results.values())
    assert reference[0] and any(reference[0].values())


@pytest.mark.parametrize("method", ["IN", "TMP_TABLE_JOIN", "UNLOGGED_TABLE_JOIN", "UNLOGGED_TABLE_IN"])
def test_restricted_exists_form_on_postgresql(pg_data, method):
    from partitioncache.key_table_script import lazy_insertion_parts

    pairs = generate_all_query_hash_pairs(_on_pg(HUB, pg_data), KEY, **_settings(pg_data["region_list"]))
    cache, db = FakeCache(), _pg_db()
    try:
        populate_query_variants(pairs, KEY, cache, db, restrict=False, variant_settings=_settings(pg_data["region_list"]))
        variant = max((v for v, _ in pairs), key=len)
        expected = cache.entries.pop(hash_query(variant))
        execution = to_population_form(variant, KEY, "exists")
        restriction = restrict_with_cache(variant, cache, KEY, _settings(pg_data["region_list"]), method=method, execution_query=execution)
        assert restriction.restricted and "EXISTS(" in restriction.query
        setup, select, teardown = lazy_insertion_parts(restriction.query)
        with db.conn.transaction(force_rollback=True):
            if setup:
                db.conn.execute(setup)
            keys = {row[0] for row in db.conn.execute(select).fetchall()}
        assert keys == expected
    finally:
        db.close()


def test_lazy_insertion_of_the_exists_form_stores_the_variant_text(pg_data):
    from partitioncache.cache_handler.postgresql_array import PostgreSQLArrayCacheHandler

    p = _pg_params()
    handler = PostgreSQLArrayCacheHandler(
        db_name=p["dbname"], db_host=p["host"], db_user=p["user"], db_password=p["password"], db_port=p["port"], db_tableprefix=f"pf_{uuid.uuid4().hex[:8]}"
    )
    try:
        handler.register_partition_key(KEY, "integer")
        pairs = generate_all_query_hash_pairs(_on_pg(HUB, pg_data), KEY, **_settings(pg_data["region_list"]))
        db = _pg_db()
        try:
            for variant, variant_hash in pairs:
                execution = to_population_form(variant, KEY, "exists")
                assert handler.set_entry_lazy(variant_hash, execution, variant, KEY) is True
                assert handler.get(variant_hash, KEY) == set(db.execute(variant))
                assert handler.get_query(variant_hash, KEY) == variant
        finally:
            db.close()
    finally:
        prefix = handler.tableprefix
        handler.cursor.execute(f"DROP TABLE IF EXISTS {prefix}_cache_{KEY}, {prefix}_queries, {prefix}_partition_metadata CASCADE")
        handler.db.commit()
        handler.close()
