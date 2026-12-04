"""Queue priority in the fragment queue: smallest_first (the default), largest_first or none, across all queued queries."""

import argparse
import logging
import os
import uuid
from unittest.mock import MagicMock, patch

import pytest

from partitioncache.queue_handler.postgresql import PostgreSQLQueueHandler
from partitioncache.queue_handler.size_priority import (
    QUEUE_PRIORITY_ENV,
    SIZE_PRIORITY_ENV,
    fragment_priority,
    fragment_size_priority,
    queue_priority_log,
    resolve_queue_priority,
    size_priority_enabled,
)


@pytest.fixture(autouse=True)
def _no_priority_environment(monkeypatch):
    monkeypatch.delenv(QUEUE_PRIORITY_ENV, raising=False)
    monkeypatch.delenv(SIZE_PRIORITY_ENV, raising=False)


def _fragment(tables: int, conditions: int = 1) -> str:
    """A fragment joining `tables` aliases of one table, with `conditions` conditions on the first."""
    aliases = [f"t{i}" for i in range(1, tables + 1)]
    joins = [f"{alias}.region_id = t1.region_id" for alias in aliases[1:]]
    own = [f"t1.x > {n}" for n in range(conditions)]
    return f"SELECT DISTINCT t1.region_id FROM {', '.join(f'readings AS {alias}' for alias in aliases)} WHERE {' AND '.join(joins + own)}"


class TestPriorityValue:
    def test_size_decides(self):
        assert fragment_size_priority(_fragment(1)) == 9
        assert fragment_size_priority(_fragment(3)) == 7
        assert fragment_size_priority(_fragment(10)) == 0

    def test_more_than_ten_tables_is_negative_and_still_ordered(self):
        assert fragment_size_priority(_fragment(11)) == -1
        assert fragment_size_priority(_fragment(12)) == -2
        assert fragment_size_priority(_fragment(12)) < fragment_size_priority(_fragment(11)) < fragment_size_priority(_fragment(10))

    def test_conditions_and_subquery_tables_do_not_count(self):
        assert fragment_size_priority(_fragment(2, conditions=5)) == fragment_size_priority(_fragment(2, conditions=1))
        with_subquery = "SELECT DISTINCT t1.region_id FROM readings AS t1 WHERE t1.region_id IN (SELECT r.region_id FROM regions AS r, stores AS s)"
        assert fragment_size_priority(with_subquery) == 9

    def test_not_a_select_keeps_priority_one(self):
        assert fragment_size_priority("SELECT a FROM x UNION SELECT a FROM y") == 1
        assert fragment_size_priority("this is not sql (") == 1


class TestPriorityValuePerRule:
    @pytest.mark.parametrize(
        "rule,expected",
        [("smallest_first", [9, 8, 7, -2]), ("largest_first", [1, 2, 3, 12]), ("none", [1, 1, 1, 1])],
    )
    def test_tables_of_the_outer_from(self, rule, expected):
        assert [fragment_priority(_fragment(tables), rule) for tables in (1, 2, 3, 12)] == expected

    def test_smallest_first_is_the_size_priority(self):
        for tables in (1, 4, 11):
            assert fragment_priority(_fragment(tables), "smallest_first") == fragment_size_priority(_fragment(tables))

    def test_largest_first_counts_neither_conditions_nor_subquery_tables(self):
        assert fragment_priority(_fragment(2, conditions=5), "largest_first") == 2
        with_subquery = "SELECT DISTINCT t1.region_id FROM readings AS t1 WHERE t1.region_id IN (SELECT r.region_id FROM regions AS r, stores AS s)"
        assert fragment_priority(with_subquery, "largest_first") == 1

    @pytest.mark.parametrize("rule", ["smallest_first", "largest_first", "none"])
    def test_not_a_select_gets_one_under_every_rule(self, rule):
        assert fragment_priority("SELECT a FROM x UNION SELECT a FROM y", rule) == 1
        assert fragment_priority("this is not sql (", rule) == 1

    def test_unknown_rule(self):
        with pytest.raises(ValueError, match="Unknown queue priority"):
            fragment_priority(_fragment(1), "biggest_first")


class TestRuleSetting:
    def test_default_is_smallest_first(self):
        assert resolve_queue_priority() == "smallest_first"

    @pytest.mark.parametrize("value", ["smallest_first", "largest_first", "none"])
    def test_argument(self, value):
        assert resolve_queue_priority(value) == value

    @pytest.mark.parametrize("size_priority,expected", [(True, "smallest_first"), (False, "none")])
    def test_size_priority_is_an_alias(self, size_priority, expected):
        assert resolve_queue_priority(size_priority=size_priority) == expected

    def test_environment(self, monkeypatch):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, " Largest_First ")
        assert resolve_queue_priority() == "largest_first"

    @pytest.mark.parametrize("value,expected", [("false", "none"), ("0", "none"), ("true", "smallest_first"), ("YES", "smallest_first")])
    def test_old_environment_variable(self, monkeypatch, value, expected):
        monkeypatch.setenv(SIZE_PRIORITY_ENV, value)
        assert resolve_queue_priority() == expected

    def test_argument_before_environment(self, monkeypatch):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "none")
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "false")
        assert resolve_queue_priority("largest_first") == "largest_first"
        assert resolve_queue_priority(size_priority=True) == "smallest_first"

    def test_new_environment_variable_before_the_old_one(self, monkeypatch):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "largest_first")
        assert resolve_queue_priority() == "largest_first"
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "false")
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "none")
        assert resolve_queue_priority() == "none"

    @pytest.mark.parametrize("queue_priority,size_priority", [("largest_first", True), ("largest_first", False), ("none", True), ("smallest_first", False)])
    def test_contradicting_arguments(self, queue_priority, size_priority):
        with pytest.raises(ValueError, match="contradicts size_priority"):
            resolve_queue_priority(queue_priority, size_priority)

    @pytest.mark.parametrize("queue_priority,size_priority", [("smallest_first", True), ("none", False)])
    def test_agreeing_arguments(self, queue_priority, size_priority):
        assert resolve_queue_priority(queue_priority, size_priority) == queue_priority

    def test_contradicting_environment(self, monkeypatch):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "largest_first")
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "true")
        with pytest.raises(ValueError, match="contradicts QUERY_QUEUE_SIZE_PRIORITY"):
            resolve_queue_priority()
        assert resolve_queue_priority("largest_first") == "largest_first", "an argument is not compared with the environment"

    def test_unknown_rule(self, monkeypatch):
        with pytest.raises(ValueError, match="Unknown queue priority 'biggest_first'"):
            resolve_queue_priority("biggest_first")
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "biggest_first")
        with pytest.raises(ValueError, match="QUERY_QUEUE_PRIORITY"):
            resolve_queue_priority()

    def test_monitor_log_keeps_the_1_1_4_line(self):
        assert [queue_priority_log(rule) for rule in ("smallest_first", "none", "largest_first")] == ["ENABLED", "DISABLED", "ENABLED (largest_first)"]

    @pytest.mark.parametrize("value,expected", [("largest_first", True), ("smallest_first", True), ("none", False)])
    def test_size_priority_enabled_follows_the_rule(self, monkeypatch, value, expected):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, value)
        assert size_priority_enabled() is expected


class TestSwitch:
    def test_default_is_on(self, monkeypatch):
        monkeypatch.delenv(SIZE_PRIORITY_ENV, raising=False)
        assert size_priority_enabled() is True

    @pytest.mark.parametrize("value,expected", [("false", False), ("0", False), ("no", False), ("true", True), ("1", True), ("YES", True)])
    def test_environment(self, monkeypatch, value, expected):
        monkeypatch.setenv(SIZE_PRIORITY_ENV, value)
        assert size_priority_enabled() is expected

    def test_explicit_setting_wins(self, monkeypatch):
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "false")
        assert size_priority_enabled(True) is True
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "true")
        assert size_priority_enabled(False) is False


def _mocked_handler():
    cursor = MagicMock()
    connection = MagicMock()
    connection.closed = False
    connection.cursor.return_value = cursor
    handler = PostgreSQLQueueHandler.__new__(PostgreSQLQueueHandler)
    handler.fragment_queue_table = "test_query_fragment_queue"
    handler.original_queue_table = "test_original_query_queue"
    handler._get_connection = MagicMock(return_value=connection)  # type: ignore[method-assign]
    return handler, connection, cursor


class TestPushStatements:
    PAIRS = [(_fragment(3), "h3"), (_fragment(1), "h1"), (_fragment(2), "h2")]

    def test_off_runs_only_the_batch_with_priority_one(self):
        handler, connection, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h3", "pk", "inserted"), (2, "h1", "pk", "inserted"), (3, "h2", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue(self.PAIRS, "pk", "integer", size_priority=False)

        assert cursor.execute.call_count == 1
        statement, params = cursor.execute.call_args.args
        assert "non_blocking_fragment_queue_batch_upsert" in statement
        assert params[4] == [1, 1, 1]
        connection.commit.assert_called_once_with()

    def test_on_lifts_only_the_fragments_this_push_created(self):
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h3", "pk", "inserted"), (2, "h1", "pk", "updated"), (3, "h2", "pk", "skipped_locked")]

        assert handler.push_to_query_fragment_queue(self.PAIRS, "pk", "integer", size_priority=True)

        batch, lift = cursor.execute.call_args_list
        assert batch.args[1][4] == [1, 1, 1], "the batch itself is the same as without size priority"
        statement, params = lift.args
        assert "priority = q.priority - 1 + s.priority" in statement.as_string(None)
        assert "q.created_at = LOCALTIMESTAMP" in statement.as_string(None)
        assert params == (["h3"], [7], "pk")

    def test_on_is_the_default(self, monkeypatch):
        monkeypatch.delenv(SIZE_PRIORITY_ENV, raising=False)
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h1", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue([(_fragment(1), "h1")], "pk", "integer")

        assert cursor.execute.call_count == 2
        assert cursor.execute.call_args.args[1] == (["h1"], [9], "pk")

    def test_environment_turns_it_off(self, monkeypatch):
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "false")
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h1", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue([(_fragment(1), "h1")], "pk", "integer")

        assert cursor.execute.call_count == 1

    @pytest.mark.parametrize("size_priority,expected", [(True, [7, 9]), (False, [1, 1])])
    def test_fallback_inserts_with_the_size_priority_and_adds_one_on_conflict(self, size_priority, expected):
        handler, _, cursor = _mocked_handler()
        cursor.execute.side_effect = [RuntimeError("helper unavailable"), None, None]

        assert handler.push_to_query_fragment_queue(self.PAIRS[:2], "pk", "integer", size_priority=size_priority)

        inserts = cursor.execute.call_args_list[1:]
        assert [call.args[1][5] for call in inserts] == expected
        assert all('priority = "test_query_fragment_queue".priority + 1' in call.args[0].as_string(None) for call in inserts)

    def test_explicit_priority_is_used_as_given(self):
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h3", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue_with_priority([(_fragment(3), "h3")], "pk", 5, "integer")

        assert cursor.execute.call_count == 1
        assert cursor.execute.call_args.args[1][4] == [5]

    def test_largest_first_lifts_only_the_fragments_this_push_created_by_their_tables(self):
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h3", "pk", "inserted"), (2, "h1", "pk", "updated"), (3, "h2", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue(self.PAIRS, "pk", "integer", queue_priority="largest_first")

        batch, lift = cursor.execute.call_args_list
        assert batch.args[1][4] == [1, 1, 1], "the batch is the same under every rule; a waiting fragment gains 1"
        assert "priority = q.priority - 1 + s.priority" in lift.args[0].as_string(None)
        assert lift.args[1] == (["h3", "h2"], [3, 2], "pk")

    def test_none_runs_only_the_batch(self):
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h3", "pk", "inserted"), (2, "h1", "pk", "inserted"), (3, "h2", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue(self.PAIRS, "pk", "integer", queue_priority="none")

        assert cursor.execute.call_count == 1

    def test_environment_chooses_largest_first(self, monkeypatch):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "largest_first")
        handler, _, cursor = _mocked_handler()
        cursor.fetchall.return_value = [(1, "h3", "pk", "inserted")]

        assert handler.push_to_query_fragment_queue([(_fragment(3), "h3")], "pk", "integer")

        assert cursor.execute.call_args.args[1] == (["h3"], [3], "pk")

    @pytest.mark.parametrize("rule,expected", [("largest_first", [3, 1]), ("none", [1, 1]), ("smallest_first", [7, 9])])
    def test_fallback_inserts_with_the_rule_and_adds_one_on_conflict(self, rule, expected):
        handler, _, cursor = _mocked_handler()
        cursor.execute.side_effect = [RuntimeError("helper unavailable"), None, None]

        assert handler.push_to_query_fragment_queue(self.PAIRS[:2], "pk", "integer", queue_priority=rule)

        inserts = cursor.execute.call_args_list[1:]
        assert [call.args[1][5] for call in inserts] == expected
        assert all('priority = "test_query_fragment_queue".priority + 1' in call.args[0].as_string(None) for call in inserts)

    def test_contradiction_raises_before_anything_is_pushed(self):
        handler, connection, cursor = _mocked_handler()

        with pytest.raises(ValueError, match="contradicts"):
            handler.push_to_query_fragment_queue(self.PAIRS, "pk", "integer", size_priority=True, queue_priority="largest_first")

        handler._get_connection.assert_not_called()  # type: ignore[attr-defined]


class TestPublicPush:
    @patch("partitioncache.queue._get_queue_handler")
    def test_unset_keeps_the_handler_call_unchanged(self, get_handler):
        from partitioncache.queue import push_to_query_fragment_queue

        handler = get_handler.return_value
        push_to_query_fragment_queue([("SELECT 1", "h")], "pk", "integer")
        handler.push_to_query_fragment_queue.assert_called_once_with([("SELECT 1", "h")], "pk", "integer", None)

    @patch("partitioncache.queue._get_queue_handler")
    def test_explicit_setting_is_passed_on(self, get_handler):
        from partitioncache.queue import push_to_query_fragment_queue

        handler = get_handler.return_value
        push_to_query_fragment_queue([("SELECT 1", "h")], "pk", "integer", size_priority=False)
        handler.push_to_query_fragment_queue.assert_called_once_with([("SELECT 1", "h")], "pk", "integer", None, size_priority=False)

    @patch("partitioncache.queue._get_queue_handler")
    def test_queue_priority_is_passed_on(self, get_handler):
        from partitioncache.queue import push_to_query_fragment_queue

        handler = get_handler.return_value
        push_to_query_fragment_queue([("SELECT 1", "h")], "pk", "integer", queue_priority="largest_first")
        handler.push_to_query_fragment_queue.assert_called_once_with([("SELECT 1", "h")], "pk", "integer", None, queue_priority="largest_first")

    @patch("partitioncache.queue._get_queue_handler")
    def test_contradiction_raises(self, get_handler):
        from partitioncache.queue import push_to_query_fragment_queue

        with pytest.raises(ValueError, match="contradicts"):
            push_to_query_fragment_queue([("SELECT 1", "h")], "pk", "integer", size_priority=False, queue_priority="largest_first")
        with pytest.raises(ValueError, match="Unknown queue priority"):
            push_to_query_fragment_queue([("SELECT 1", "h")], "pk", "integer", queue_priority="biggest_first")  # type: ignore[arg-type]
        get_handler.assert_not_called()

    @pytest.mark.parametrize("environment", [{QUEUE_PRIORITY_ENV: "biggest_first"}, {QUEUE_PRIORITY_ENV: "largest_first", SIZE_PRIORITY_ENV: "true"}])
    def test_a_wrong_environment_returns_false(self, monkeypatch, caplog, environment):
        from partitioncache.queue import push_to_query_fragment_queue

        for name, value in environment.items():
            monkeypatch.setenv(name, value)
        handler, connection, _ = _mocked_handler()
        with patch("partitioncache.queue._get_queue_handler", return_value=handler), caplog.at_level(logging.ERROR, logger="PartitionCache"):
            assert push_to_query_fragment_queue([(_fragment(1), "h1")], "pk", "integer") is False

        handler._get_connection.assert_not_called()  # type: ignore[attr-defined]
        assert any("Failed to push query variants" in r.getMessage() for r in caplog.records)
        with pytest.raises(ValueError):
            handler.push_to_query_fragment_queue([(_fragment(1), "h1")], "pk", "integer")

    def test_redis_accepts_and_ignores_it(self):
        from partitioncache.queue_handler.redis import RedisQueueHandler

        handler = RedisQueueHandler.__new__(RedisQueueHandler)
        connection = MagicMock()
        handler._get_redis_connection = MagicMock(return_value=connection)  # type: ignore[method-assign]
        handler._get_queue_key = MagicMock(return_value="q")  # type: ignore[method-assign]

        assert handler.push_to_query_fragment_queue([("SELECT 1", "h1"), ("SELECT 2", "h2")], "pk", "integer", size_priority=True)

        pushed = [call.args for call in connection.pipeline.return_value.rpush.call_args_list]
        assert [args[0] for args in pushed] == ["q", "q"]
        assert ['"h1"' in args[1] for args in pushed] == [True, False]

    @staticmethod
    def _redis():
        from partitioncache.queue_handler.redis import RedisQueueHandler

        handler = RedisQueueHandler.__new__(RedisQueueHandler)
        connection = MagicMock()
        handler._get_redis_connection = MagicMock(return_value=connection)  # type: ignore[method-assign]
        handler._get_queue_key = MagicMock(return_value="q")  # type: ignore[method-assign]
        return handler, connection

    def test_redis_ignores_a_queue_priority_with_one_warning(self, caplog):
        handler, connection = self._redis()

        with caplog.at_level(logging.WARNING, logger="PartitionCache"):
            for _ in range(3):
                assert handler.push_to_query_fragment_queue([("SELECT 2", "h2"), ("SELECT 1", "h1")], "pk", "integer", queue_priority="largest_first")

        warnings = [r.getMessage() for r in caplog.records if "no priorities" in r.getMessage()]
        assert warnings == ["The Redis queue has no priorities and pops in push order; queue priority 'largest_first' is ignored"]
        pushed = [call.args[1] for call in connection.pipeline.return_value.rpush.call_args_list]
        assert ['"h2"' in data for data in pushed[:2]] == [True, False], "push order is kept"

    def test_redis_warns_for_the_environment_too(self, monkeypatch, caplog):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "smallest_first")
        handler, _ = self._redis()

        with caplog.at_level(logging.WARNING, logger="PartitionCache"):
            assert handler.push_to_query_fragment_queue([("SELECT 1", "h1")], "pk", "integer")

        assert any("queue priority 'smallest_first' is ignored" in r.getMessage() for r in caplog.records)

    @pytest.mark.parametrize("options", [{}, {"queue_priority": "none"}, {"size_priority": True}, {"size_priority": False}])
    def test_redis_is_silent_without_a_rule(self, options, caplog):
        handler, _ = self._redis()

        with caplog.at_level(logging.WARNING, logger="PartitionCache"):
            assert handler.push_to_query_fragment_queue([("SELECT 1", "h1")], "pk", "integer", **options)

        assert not [r for r in caplog.records if "no priorities" in r.getMessage()]


class TestCommandLine:
    def _parse(self, *argv: str):
        import argparse

        from partitioncache.cli.common_args import add_queue_args

        parser = argparse.ArgumentParser()
        add_queue_args(parser)
        return parser.parse_args(list(argv))

    def test_flag(self):
        assert self._parse().size_priority is None
        assert self._parse("--size-priority").size_priority is True
        assert self._parse("--no-size-priority").size_priority is False

    def test_queue_priority_option(self, capsys):
        assert self._parse().queue_priority is None
        assert self._parse("--queue-priority", "largest_first").queue_priority == "largest_first"
        with pytest.raises(SystemExit):
            self._parse("--queue-priority", "biggest_first")
        assert "invalid choice" in capsys.readouterr().err

    def _check(self, *argv: str) -> None:
        from partitioncache.cli.common_args import add_queue_args, check_queue_priority_args

        parser = argparse.ArgumentParser()
        add_queue_args(parser)
        check_queue_priority_args(parser, parser.parse_args(list(argv)))

    def test_check_accepts_agreeing_settings(self, monkeypatch):
        self._check()
        self._check("--queue-priority", "none", "--no-size-priority")
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "largest_first")
        monkeypatch.setenv(SIZE_PRIORITY_ENV, "true")
        self._check("--queue-priority", "largest_first")

    @pytest.mark.parametrize(
        "argv,environment,message",
        [
            (("--queue-priority", "largest_first", "--size-priority"), {}, "contradicts size_priority"),
            ((), {QUEUE_PRIORITY_ENV: "largest_first", SIZE_PRIORITY_ENV: "true"}, "contradicts QUERY_QUEUE_SIZE_PRIORITY"),
            ((), {QUEUE_PRIORITY_ENV: "biggest_first"}, "Unknown queue priority"),
        ],
    )
    def test_check_refuses(self, monkeypatch, capsys, argv, environment, message):
        for name, value in environment.items():
            monkeypatch.setenv(name, value)
        with pytest.raises(SystemExit):
            self._check(*argv)
        assert message in capsys.readouterr().err

    @pytest.mark.parametrize("module", ["add_to_cache", "monitor_cache_queue"])
    def test_both_commands_have_the_option(self, module, capsys):
        import importlib

        main = importlib.import_module(f"partitioncache.cli.{module}").main
        with patch("sys.argv", [module, "--help"]), pytest.raises(SystemExit):
            main()
        help_text = capsys.readouterr().out
        assert "--queue-priority {smallest_first,largest_first,none}" in help_text
        assert "--size-priority" in help_text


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


def _query(statement: str) -> list[tuple]:
    import psycopg

    with psycopg.connect(**_pg_params(), autocommit=True) as conn:
        cursor = conn.execute(statement)  # type: ignore[arg-type]
        return cursor.fetchall() if cursor.description else []


class _WithoutHelper:
    """A connection whose cursors fail the batch helper call, as on a database where the helper is missing."""

    def __init__(self, connection):
        self._connection = connection

    def cursor(self, *args, **kwargs):
        return _WithoutHelperCursor(self._connection.cursor(*args, **kwargs))

    def __getattr__(self, name):
        return getattr(self._connection, name)


class _WithoutHelperCursor:
    def __init__(self, cursor):
        self._cursor = cursor

    def execute(self, statement, *args, **kwargs):
        if "non_blocking_fragment_queue_batch_upsert" in str(statement):
            raise RuntimeError("helper unavailable")
        return self._cursor.execute(statement, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class TestAgainstPostgreSQL:
    """Pop order of the PostgreSQL fragment queue, with the batch helper and with the fallback statements."""

    @pytest.fixture
    def queue(self):
        handler = PostgreSQLQueueHandler(**_pg_params(), table_prefix=f"pcache_sizeprio_{uuid.uuid4().hex[:8]}")
        yield handler
        handler.close()
        _query(f'DROP TABLE IF EXISTS "{handler.fragment_queue_table}", "{handler.original_queue_table}" CASCADE')

    # Two queries: query A has fragments of 3, 2 and 1 tables, query B (pushed later) of 2 and 1 tables
    QUERY_A = [(_fragment(1), "a1"), (_fragment(2, 2), "a2"), (_fragment(3, 3), "a3")]
    QUERY_B = [(_fragment(1, 4), "b1"), (_fragment(2, 5), "b2")]

    def _pop_all(self, queue) -> list[str]:
        popped = []
        while (entry := queue.pop_from_query_fragment_queue()) is not None:
            popped.append(entry[1])
        return popped

    def _priorities(self, queue) -> dict[str, int]:
        return dict(_query(f'SELECT hash, priority FROM "{queue.fragment_queue_table}"'))  # type: ignore[arg-type]

    @pytest.fixture(params=["helper", "fallback"])
    def push_path(self, request):
        """The batch helper, or the per-row fallback statements used where the helper is missing."""
        if request.param == "helper":
            yield
            return
        original = PostgreSQLQueueHandler._get_connection
        with patch.object(PostgreSQLQueueHandler, "_get_connection", lambda handler: _WithoutHelper(original(handler))):
            yield

    def test_on_pops_the_smaller_fragments_of_both_queries_first(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", size_priority=True)
        assert queue.push_to_query_fragment_queue(self.QUERY_B, "region_id", "integer", size_priority=True)

        assert self._priorities(queue) == {"a1": 9, "b1": 9, "a2": 8, "b2": 8, "a3": 7}
        assert self._pop_all(queue) == ["a1", "b1", "a2", "b2", "a3"]

    def test_off_pops_in_push_order(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", size_priority=False)
        assert queue.push_to_query_fragment_queue(self.QUERY_B, "region_id", "integer", size_priority=False)

        assert set(self._priorities(queue).values()) == {1}
        assert self._pop_all(queue) == ["a1", "a2", "a3", "b1", "b2"]

    def test_a_query_pushed_again_keeps_its_order_and_gains_one(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", size_priority=True)
        assert queue.push_to_query_fragment_queue(self.QUERY_B, "region_id", "integer", size_priority=True)
        # Query A again: all its fragments are waiting, its smaller sub-fragments included, so each gets +1
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", size_priority=True)

        assert self._priorities(queue) == {"a1": 10, "a2": 9, "a3": 8, "b1": 9, "b2": 8}
        popped = self._pop_all(queue)
        assert [h for h in popped if h.startswith("a")] == ["a1", "a2", "a3"]
        assert [h for h in popped if h.startswith("b")] == ["b1", "b2"]
        # At equal priority the older fragment pops first: a2 before b1, a3 before b2
        assert popped == ["a1", "a2", "b1", "a3", "b2"]

    def test_a_repush_within_one_push_adds_one(self, queue, push_path):
        assert queue.push_to_query_fragment_queue([(_fragment(2), "x"), (_fragment(2), "x")], "region_id", "integer", size_priority=True)

        assert self._priorities(queue) == {"x": 9}

    def test_more_than_ten_tables_pops_last(self, queue, push_path):
        large = [(_fragment(12), "t12"), (_fragment(11), "t11")]
        assert queue.push_to_query_fragment_queue(large + self.QUERY_A, "region_id", "integer", size_priority=True)

        assert self._priorities(queue)["t12"] == -2
        assert self._pop_all(queue) == ["a1", "a2", "a3", "t11", "t12"]

    def test_explicit_priority_is_kept(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", size_priority=True)
        assert queue.push_to_query_fragment_queue_with_priority([(_fragment(3), "urgent")], "region_id", 100, "integer")

        assert self._priorities(queue)["urgent"] == 100
        assert self._pop_all(queue)[0] == "urgent"

    def test_largest_first_pops_the_larger_fragments_of_both_queries_first(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", queue_priority="largest_first")
        assert queue.push_to_query_fragment_queue(self.QUERY_B, "region_id", "integer", queue_priority="largest_first")

        assert self._priorities(queue) == {"a3": 3, "a2": 2, "b2": 2, "a1": 1, "b1": 1}
        # At equal priority the older fragment pops first: a2 before b2, a1 before b1
        assert self._pop_all(queue) == ["a3", "a2", "b2", "a1", "b1"]

    def test_largest_first_a_query_pushed_again_gains_one(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", queue_priority="largest_first")
        assert queue.push_to_query_fragment_queue(self.QUERY_B, "region_id", "integer", queue_priority="largest_first")
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", queue_priority="largest_first")

        assert self._priorities(queue) == {"a3": 4, "a2": 3, "a1": 2, "b2": 2, "b1": 1}
        assert self._pop_all(queue) == ["a3", "a2", "a1", "b2", "b1"]

    def test_largest_first_from_the_environment_and_a_statement_that_is_not_a_select(self, queue, push_path, monkeypatch):
        monkeypatch.setenv(QUEUE_PRIORITY_ENV, "largest_first")
        union = ("SELECT region_id FROM readings UNION SELECT region_id FROM regions", "u")
        assert queue.push_to_query_fragment_queue([union, *self.QUERY_A], "region_id", "integer")

        assert self._priorities(queue) == {"u": 1, "a1": 1, "a2": 2, "a3": 3}
        assert self._pop_all(queue) == ["a3", "a2", "u", "a1"]

    def test_none_pops_in_push_order(self, queue, push_path):
        assert queue.push_to_query_fragment_queue(self.QUERY_A, "region_id", "integer", queue_priority="none")
        assert queue.push_to_query_fragment_queue(self.QUERY_B, "region_id", "integer", queue_priority="none")

        assert self._pop_all(queue) == ["a1", "a2", "a3", "b1", "b2"]

    def test_a_fragment_another_session_created_is_not_lifted(self, queue):
        """The helper reports an insert that met another session's committed row through ON CONFLICT as inserted."""
        assert queue.push_to_query_fragment_queue([(_fragment(2), "x")], "region_id", "integer", size_priority=False)

        conn = queue._get_connection()
        queue._lift_created_fragments(conn.cursor(), [(_fragment(2), "x")], "region_id", [(1, "x", "region_id", "inserted")])
        conn.commit()
        conn.close()

        assert self._priorities(queue) == {"x": 1}
