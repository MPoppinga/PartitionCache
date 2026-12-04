"""
Unit tests for the monitor cache queue module.
"""

import logging
import os
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from partitioncache.cli.monitor_cache_queue import (
    apply_cache_optimization,
    fragment_executor,
    print_status,
    query_fragment_processor,
    run_and_store_query,
)


@pytest.fixture
def mock_env():
    """Mock environment variables for testing."""
    env_vars = {
        "QUERY_QUEUE_PROVIDER": "redis",
        "REDIS_HOST": "localhost",
        "REDIS_PORT": "6379",
        "QUERY_QUEUE_REDIS_DB": "1",
        "QUERY_QUEUE_REDIS_QUEUE_KEY": "test_queue",
    }
    with patch.dict(os.environ, env_vars):
        yield


@pytest.fixture
def mock_args():
    """Mock command line arguments."""
    args = Mock()
    args.partition_key = "partition_key"
    args.cache_backend = "rocksdb_set"
    args.db_backend = "sqlite"
    args.db_dir = "test.db"
    args.max_processes = 2
    args.limit = None
    args.long_running_query_timeout = "0"
    args.close = False
    # Add common variant generation args
    args.min_component_size = 1
    args.follow_graph = True
    args.no_auto_detect_partition_join = False
    args.max_component_size = None
    args.partition_join_table = None
    args.no_warn_partition_key = False
    args.bucket_steps = 1.0
    args.add_constraints = None
    args.remove_constraints_all = None
    args.remove_constraints_add = None
    args.skip_partition_key_joins = []
    # Add cache optimization args - disable by default for tests
    args.enable_cache_optimization = False
    args.disable_cache_optimization = True
    args.min_cache_hits = 1
    args.max_restriction_keys = None
    args.cache_optimization_method = "IN"
    args.prefer_lazy_optimization = True
    args.join_every_table = False
    args.isolate_key_table_join = False
    args.population_form = "distinct"
    args.population_key_unique = False
    args.planner_collapse_limit = None
    args.fold_key_subqueries = None
    # Add DuckDB acceleration args
    args.enable_duckdb_acceleration = False
    # Add bitsize arg
    args.bitsize = None
    # Add other processing args
    args.status_log_interval = 10
    args.disable_optimized_polling = False
    args.force_recalculate = False
    args.log_query_times = None
    args.disable_lazy_insertion = False
    args.size_priority = None
    args.queue_priority = None
    return args


@pytest.fixture
def mock_redis():
    """Mock Redis connection."""
    with patch("partitioncache.cli.monitor_cache_queue.redis.Redis") as mock_redis_class:
        redis_instance = Mock()
        mock_redis_class.return_value = redis_instance
        yield redis_instance


class TestQueryFragmentProcessor:
    """Test query fragment processor functionality."""

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.generate_all_query_hash_pairs")
    @patch("partitioncache.cli.monitor_cache_queue.push_to_query_fragment_queue")
    def test_listed_partition_keys_skip_partition_key_joins(self, mock_push_fragments, mock_generate, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        """--skip-partition-key-joins applies per partition key, as lookups of a temporal key need it."""
        mock_generate.return_value = [("SELECT DISTINCT t1.w FROM ev t1", "hash1")]
        mock_args.skip_partition_key_joins = ["w"]
        for partition_key, expected in (("w", True), ("other", False)):
            mock_exit_event.is_set.side_effect = [False, True]
            mock_pop_blocking.return_value = ("SELECT * FROM ev", partition_key, "integer")
            query_fragment_processor(mock_args, (None, None, None))
            assert mock_generate.call_args[1]["skip_partition_key_joins"] is expected

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue")
    @patch("partitioncache.cli.monitor_cache_queue.generate_all_query_hash_pairs")
    @patch("partitioncache.cli.monitor_cache_queue.push_to_query_fragment_queue")
    def test_query_fragment_processor_success(self, mock_push_fragments, mock_generate, mock_pop, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        """Test successful query fragment processing."""
        # Setup mocks
        mock_exit_event.is_set.side_effect = [False, True]  # Run once then exit
        mock_pop_blocking.return_value = ("SELECT * FROM test_table", "test_partition_key", "integer")
        mock_generate.return_value = [("SELECT DISTINCT t1.partition_key FROM test_table t1", "hash1")]

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            # Create constraint args tuple
            constraint_args = (None, None, None)  # (add_constraints, remove_constraints_all, remove_constraints_add)
            query_fragment_processor(mock_args, constraint_args)
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        # Verify calls
        mock_pop_blocking.assert_called_once()
        mock_generate.assert_called_once_with(
            "SELECT * FROM test_table",
            "test_partition_key",
            min_component_size=mock_args.min_component_size,
            follow_graph=mock_args.follow_graph,
            keep_all_attributes=True,
            auto_detect_partition_join=not mock_args.no_auto_detect_partition_join,
            max_component_size=mock_args.max_component_size,
            partition_join_table=mock_args.partition_join_table,
            warn_no_partition_key=not mock_args.no_warn_partition_key,
            bucket_steps=mock_args.bucket_steps,
            add_constraints=None,
            remove_constraints_all=None,
            remove_constraints_add=None,
            skip_partition_key_joins=False,
            geometry_column=None,
            max_conditions_removed=mock_args.max_conditions_removed,
        )
        mock_push_fragments.assert_called_once_with(
            [("SELECT DISTINCT t1.partition_key FROM test_table t1", "hash1")], "test_partition_key", "integer", cache_backend=None, size_priority=None, queue_priority=None
        )

    @pytest.mark.parametrize("size_priority", [True, False])
    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.generate_all_query_hash_pairs")
    @patch("partitioncache.cli.monitor_cache_queue.push_to_query_fragment_queue")
    def test_query_fragment_processor_passes_size_priority(
        self, mock_push_fragments, mock_generate, mock_pop_blocking, mock_exit_event, size_priority, mock_args, mock_env
    ):
        """--size-priority / --no-size-priority reach the push of the generated fragments."""
        mock_exit_event.is_set.side_effect = [False, True]
        mock_pop_blocking.return_value = ("SELECT * FROM test_table", "test_partition_key", "integer")
        mock_generate.return_value = [("SELECT DISTINCT t1.partition_key FROM test_table t1", "hash1")]
        mock_args.size_priority = size_priority

        query_fragment_processor(mock_args, (None, None, None))

        assert mock_push_fragments.call_args.kwargs["size_priority"] is size_priority

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue")
    def test_query_fragment_processor_empty_queue(self, mock_pop, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        """Test query fragment processor with empty queue."""
        mock_exit_event.is_set.side_effect = [False, True]  # Run once then exit
        mock_pop_blocking.return_value = None  # Empty queue

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            # Create constraint args tuple
            constraint_args = (None, None, None)  # (add_constraints, remove_constraints_all, remove_constraints_add)
            query_fragment_processor(mock_args, constraint_args)
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        mock_pop_blocking.assert_called_once()

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue")
    def test_query_fragment_processor_error_handling(self, mock_pop, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        """Test query fragment processor error handling."""
        mock_exit_event.is_set.side_effect = [False, True]  # Run once then exit
        mock_pop_blocking.side_effect = Exception("Test error")

        with patch("time.sleep") as mock_sleep:
            # Monkey patch args into the module
            import partitioncache.cli.monitor_cache_queue as mcq_module

            original_args = getattr(mcq_module, "args", None)
            mcq_module.args = mock_args

            try:
                # Create constraint args tuple
                constraint_args = (None, None, None)  # (add_constraints, remove_constraints_all, remove_constraints_add)
                query_fragment_processor(mock_args, constraint_args)
            finally:
                # Restore original args
                if original_args is not None:
                    mcq_module.args = original_args
                else:
                    delattr(mcq_module, "args")

        mock_sleep.assert_called_once_with(1)

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue")
    @patch("partitioncache.cli.monitor_cache_queue.generate_all_query_hash_pairs")
    @patch("partitioncache.cli.monitor_cache_queue.push_to_query_fragment_queue")
    def test_query_fragment_processor_with_constraints(self, mock_push_fragments, mock_generate, mock_pop, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        """Test query fragment processing with constraint arguments."""
        # Setup mocks
        mock_exit_event.is_set.side_effect = [False, True]  # Run once then exit
        mock_pop_blocking.return_value = ("SELECT * FROM test_table", "test_partition_key", "integer")
        mock_generate.return_value = [("SELECT DISTINCT t1.partition_key FROM test_table t1", "hash1")]

        # Test specific constraint args
        add_constraints = {"test_table": "status = 'active'"}
        remove_constraints_all = ["size", "color"]
        remove_constraints_add = ["category"]
        constraint_args = (add_constraints, remove_constraints_all, remove_constraints_add)

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            query_fragment_processor(mock_args, constraint_args)
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        # Verify generate_all_query_hash_pairs was called with correct constraint args
        mock_generate.assert_called_once()
        call_kwargs = mock_generate.call_args[1]
        assert call_kwargs["add_constraints"] == add_constraints
        assert call_kwargs["remove_constraints_all"] == remove_constraints_all
        assert call_kwargs["remove_constraints_add"] == remove_constraints_add


class TestRunAndStoreQuery:
    """Test run and store query functionality."""

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_run_and_store_query_success(self, mock_get_db, mock_get_cache, mock_args):
        """Test successful query execution and storage."""
        # Setup mocks
        mock_cache = Mock()
        # Make sure the mock doesn't have lazy insertion methods
        # so it uses the traditional path
        del mock_cache.set_cache_lazy
        del mock_cache.set_entry_lazy
        mock_get_cache.return_value = mock_cache

        mock_db = Mock()
        mock_db.execute.return_value = [1, 2, 3]
        mock_get_db.return_value = mock_db

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            result = run_and_store_query("SELECT * FROM test", "test_hash", "test_partition_key", "integer")
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        assert result is True
        mock_cache.set_cache.assert_called_once_with("test_hash", {1, 2, 3}, "test_partition_key")
        mock_db.close.assert_called_once()

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_run_and_store_query_lazy_entry_without_lazy_intersection(self, mock_get_db, mock_get_cache, mock_args):
        """Spatial handlers such as rocksdict_h3_grouped populate lazily but are no AbstractCacheHandler_Lazy."""
        mock_args.force_recalculate = False
        mock_args.disable_lazy_insertion = False
        # Lazy insertion runs the fragment on the handler's connection, so it must be the data database
        mock_args.db_backend = "postgresql"
        mock_args.db_name = "gis"
        mock_cache = Mock(spec=["set_cache_lazy", "set_entry_lazy", "register_partition_key", "close"])
        mock_cache.pg_conn = SimpleNamespace(info=SimpleNamespace(host="localhost", port=5432, dbname="gis"))
        mock_cache.set_entry_lazy.return_value = True
        mock_get_cache.return_value = mock_cache

        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            with patch.dict(os.environ, {"DB_HOST": "localhost", "DB_PORT": "5432"}):
                os.environ.pop("PG_DB_HOST", None)
                os.environ.pop("PG_DB_PORT", None)
                result = run_and_store_query("SELECT geom FROM pois", "geo_hash", "spatial_h3", "geometry", item_cache_backend="rocksdict_h3_grouped")
        finally:
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        assert result is True
        mock_cache.set_entry_lazy.assert_called_once_with("geo_hash", "SELECT geom FROM pois", "SELECT geom FROM pois", "spatial_h3")
        mock_get_db.assert_not_called()

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_run_and_store_query_limit_reached(self, mock_get_db, mock_get_cache, mock_args):
        """Test query execution with limit reached."""
        mock_args.limit = 2

        mock_cache = Mock()
        # Make sure the mock doesn't have lazy insertion methods
        del mock_cache.set_cache_lazy
        del mock_cache.set_entry_lazy
        mock_get_cache.return_value = mock_cache

        mock_db = Mock()
        mock_db.execute.return_value = [1, 2, 3]  # 3 results, limit is 2
        mock_get_db.return_value = mock_db

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            result = run_and_store_query("SELECT * FROM test", "test_hash", "test_partition_key", "integer")
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        assert result is True
        mock_cache.set_query_status.assert_called_once_with("test_hash", "test_partition_key", "limit", query="SELECT * FROM test")
        mock_cache.set_cache.assert_not_called()

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_run_and_store_query_timeout(self, mock_get_db, mock_get_cache, mock_args):
        """Test query execution with timeout."""
        import psycopg

        mock_cache = Mock()
        # Make sure the mock doesn't have lazy insertion methods
        del mock_cache.set_cache_lazy
        del mock_cache.set_entry_lazy
        mock_get_cache.return_value = mock_cache

        mock_db = Mock()
        mock_db.execute.side_effect = psycopg.OperationalError("statement timeout")
        mock_get_db.return_value = mock_db

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            result = run_and_store_query("SELECT * FROM test", "test_hash", "test_partition_key", "integer")
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        assert result is True
        mock_cache.set_query_status.assert_called_once_with("test_hash", "test_partition_key", "timeout", query="SELECT * FROM test")

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_non_psycopg_execution_error_marks_failed_and_caches_nothing(self, mock_get_db, mock_get_cache, mock_args):
        """A sqlite3/mysql error is a failure, never an empty result."""
        import sqlite3

        import partitioncache.cli.monitor_cache_queue as mcq_module

        mock_cache = Mock()
        del mock_cache.set_cache_lazy
        del mock_cache.set_entry_lazy
        mock_get_cache.return_value = mock_cache
        mock_db = Mock()
        mock_db.execute.side_effect = sqlite3.OperationalError("no such table: t")
        mock_get_db.return_value = mock_db

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args
        try:
            result = run_and_store_query("SELECT * FROM t", "test_hash", "test_partition_key", "integer")
        finally:
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        assert result is False
        mock_cache.set_cache.assert_not_called()
        mock_cache.set_query_status.assert_called_once_with("test_hash", "test_partition_key", "failed", query="SELECT * FROM t")
        mock_db.close.assert_called_once()

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_run_and_store_query_error(self, mock_get_db, mock_get_cache, mock_args):
        """Test query execution with general error."""
        mock_get_cache.side_effect = Exception("Cache error")

        with patch("builtins.open", create=True):
            with patch("os.makedirs", create=True):
                # Monkey patch args into the module
                import partitioncache.cli.monitor_cache_queue as mcq_module

                original_args = getattr(mcq_module, "args", None)
                mcq_module.args = mock_args

                try:
                    result = run_and_store_query("SELECT * FROM test", "test_hash", "test_partition_key", "integer")
                finally:
                    # Restore original args
                    if original_args is not None:
                        mcq_module.args = original_args
                    else:
                        delattr(mcq_module, "args")

        assert result is False

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_log_query_times_functionality(self, mock_get_db, mock_get_cache, mock_args, tmp_path):
        """Test that query times are logged when --log-query-times is specified."""
        # Setup mocks
        mock_cache = Mock()
        # Make sure the mock doesn't have lazy insertion methods
        del mock_cache.set_cache_lazy
        del mock_cache.set_entry_lazy
        mock_get_cache.return_value = mock_cache

        mock_db = Mock()
        mock_db.execute.return_value = [1, 2, 3]
        mock_get_db.return_value = mock_db

        # Set up log file path
        log_file = tmp_path / "query_times.csv"
        mock_args.log_query_times = str(log_file)

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        original_query_time_file = getattr(mcq_module, "query_time_file", None)

        mcq_module.args = mock_args

        # Initialize query time logging
        mcq_module.initialize_query_time_logging()

        try:
            result = run_and_store_query("SELECT * FROM test", "test_hash", "test_partition_key", "integer")
        finally:
            # Close query time logging
            mcq_module.close_query_time_logging()

            # Restore original args and file handle
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")
            mcq_module.query_time_file = original_query_time_file

        assert result is True

        # Verify log file was created and contains the expected entry
        assert log_file.exists()
        log_content = log_file.read_text()
        assert log_content.startswith("test_hash,")

        # Verify the execution time is a valid float
        lines = log_content.strip().split('\n')
        assert len(lines) == 1
        hash_part, time_part = lines[0].split(',')
        assert hash_part == "test_hash"
        execution_time = float(time_part)
        assert execution_time >= 0  # Timing value from mocked instant execution
        assert execution_time < 1.0  # Mocked DB calls should complete in well under 1 second


class TestPrintStatus:
    """Test print status functionality."""

    def test_print_status_basic(self, caplog):
        """Test basic print status."""
        with caplog.at_level(logging.INFO):
            print_status(5, 3)
        assert "Active processes: 5, Pending jobs: 3, Original query queue: 0, Query fragment queue: 0" in caplog.text

    def test_print_status_with_queues(self, caplog):
        """Test print status with queue lengths."""
        with caplog.at_level(logging.INFO):
            print_status(2, 1, 10, 5)
        assert "Active processes: 2, Pending jobs: 1, Original query queue: 10, Query fragment queue: 5" in caplog.text




class TestFragmentExecutorComponents:
    """Test components of fragment executor."""

    def test_fragment_executor_empty_queue(self, mock_args, mock_env):
        """Test fragment executor with empty query fragment queue."""
        # Set up mock args with required attributes
        mock_args.status_log_interval = 10
        mock_args.disable_optimized_polling = False
        mock_args.cache_backend = "redis_set"

        with patch("partitioncache.cli.monitor_cache_queue.exit_event") as mock_exit_event:
            with patch("partitioncache.cli.monitor_cache_queue.pop_from_query_fragment_queue") as mock_pop:
                with patch("partitioncache.cli.monitor_cache_queue.pop_from_query_fragment_queue_blocking") as mock_pop_blocking:
                    with patch("partitioncache.cli.monitor_cache_queue.get_cache_handler") as mock_get_cache:
                        with patch("partitioncache.cli.monitor_cache_queue.get_queue_lengths") as mock_get_lengths:
                            with patch("partitioncache.cli.monitor_cache_queue.time.time") as mock_time:
                                # Create a counter to limit iterations
                                call_count = [0]
                                def mock_exit_side_effect():
                                    call_count[0] += 1
                                    return call_count[0] > 3  # Exit after a few calls
                                mock_exit_event.is_set.side_effect = mock_exit_side_effect
                                mock_pop.return_value = None  # Empty queue
                                mock_pop_blocking.return_value = None
                                mock_get_lengths.return_value = {"original_query_queue": 0, "query_fragment_queue": 0}
                                mock_time.return_value = 1000.0

                                mock_cache = Mock()
                                mock_get_cache.return_value = mock_cache

                                # Monkey patch args
                                import partitioncache.cli.monitor_cache_queue as mcq_module

                                original_args = getattr(mcq_module, "args", None)
                                mcq_module.args = mock_args

                                try:
                                    # This would normally run forever, but our mock will exit after one iteration
                                    fragment_executor()
                                finally:
                                    # Restore original values
                                    if original_args is not None:
                                        mcq_module.args = original_args
                                    else:
                                        delattr(mcq_module, "args")

                                # Either regular or blocking pop should be called
                                assert mock_pop.called or mock_pop_blocking.called

    def test_fragment_executor_cached_query(self, mock_args, mock_env):
        """Test fragment executor with already cached query."""
        # Set up mock args with required attributes
        mock_args.status_log_interval = 10
        mock_args.disable_optimized_polling = False
        mock_args.cache_backend = "redis_set"

        with patch("partitioncache.cli.monitor_cache_queue.exit_event") as mock_exit_event:
            with patch("partitioncache.cli.monitor_cache_queue.pop_from_query_fragment_queue") as mock_pop:
                with patch("partitioncache.cli.monitor_cache_queue.pop_from_query_fragment_queue_blocking") as mock_pop_blocking:
                    with patch("partitioncache.cli.monitor_cache_queue.get_cache_handler") as mock_get_cache:
                        with patch("partitioncache.cli.monitor_cache_queue.get_queue_lengths") as mock_get_lengths:
                            with patch("partitioncache.cli.monitor_cache_queue.time.time") as mock_time:
                                # Create a counter to limit iterations
                                call_count = [0]
                                def mock_exit_side_effect():
                                    call_count[0] += 1
                                    return call_count[0] > 3  # Exit after a few calls
                                mock_exit_event.is_set.side_effect = mock_exit_side_effect
                                # Return cached query once, then None to prevent infinite loop
                                mock_pop.side_effect = [("SELECT * FROM test", "cached_hash", "test_partition_key", "integer", None), None]
                                mock_pop_blocking.side_effect = [("SELECT * FROM test", "cached_hash", "test_partition_key", "integer", None), None]
                                mock_get_lengths.return_value = {"original_query_queue": 0, "query_fragment_queue": 0}
                                mock_time.return_value = 1000.0

                                mock_cache = Mock()
                                mock_cache.exists.return_value = True  # Already in cache
                                mock_get_cache.return_value = mock_cache

                                # Monkey patch args
                                import partitioncache.cli.monitor_cache_queue as mcq_module

                                original_args = getattr(mcq_module, "args", None)
                                mcq_module.args = mock_args

                                try:
                                    fragment_executor()
                                finally:
                                    # Restore original values
                                    if original_args is not None:
                                        mcq_module.args = original_args
                                    else:
                                        delattr(mcq_module, "args")

                                mock_cache.exists.assert_called_with("cached_hash", "test_partition_key", check_query=False)

    def test_force_recalculate_cache_check_bypass(self, mock_args, mock_env):
        """Test that force-recalculate bypasses cache existence check."""
        # Set up mock args with force_recalculate enabled
        mock_args.force_recalculate = True
        mock_args.max_processes = 2

        with patch("partitioncache.cli.monitor_cache_queue.get_cache_handler") as mock_get_cache:
            mock_cache = Mock()
            mock_cache.exists.return_value = True  # Query already exists in cache
            mock_get_cache.return_value = mock_cache

            # Simulate the cache check logic from fragment_executor
            hash_value = "test_hash"
            partition_key = "test_partition_key"

            # Mock the module args
            import partitioncache.cli.monitor_cache_queue as mcq_module
            original_args = getattr(mcq_module, "args", None)
            mcq_module.args = mock_args

            try:
                # Test the logic that would normally skip cached queries
                should_skip = not mock_args.force_recalculate and mock_cache.exists(hash_value, partition_key, check_query=False)
                should_process_anyway = mock_args.force_recalculate and mock_cache.exists(hash_value, partition_key, check_query=False)

                # With force_recalculate=True, should NOT skip even if cache exists
                assert should_skip is False
                assert should_process_anyway is True

                # Verify cache check was called
                mock_cache.exists.assert_called_with(hash_value, partition_key, check_query=False)

            finally:
                # Restore original args
                if original_args is not None:
                    mcq_module.args = original_args
                else:
                    delattr(mcq_module, "args")


class TestIntegration:
    """Integration tests for monitor cache queue."""

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue")
    @patch("partitioncache.cli.monitor_cache_queue.generate_all_query_hash_pairs")
    @patch("partitioncache.cli.monitor_cache_queue.push_to_query_fragment_queue")
    def test_end_to_end_fragment_processing(self, mock_push_to_outgoing, mock_generate, mock_pop, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        """Test end-to-end fragment processing workflow."""
        # Setup mocks for one iteration
        mock_exit_event.is_set.side_effect = [False, True]
        mock_pop_blocking.return_value = ("SELECT * FROM test_table WHERE id = 1", "test_partition_key", "integer")
        mock_generate.return_value = [("SELECT DISTINCT t1.partition_key FROM test_table t1 WHERE t1.id = 1", "hash1")]
        mock_push_to_outgoing.return_value = True

        # Monkey patch args into the module
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args

        try:
            # Create constraint args tuple
            constraint_args = (None, None, None)  # (add_constraints, remove_constraints_all, remove_constraints_add)
            query_fragment_processor(mock_args, constraint_args)
        finally:
            # Restore original args
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        # Verify the workflow
        mock_pop_blocking.assert_called_once()
        mock_generate.assert_called_once_with(
            "SELECT * FROM test_table WHERE id = 1",
            "test_partition_key",
            min_component_size=mock_args.min_component_size,
            follow_graph=mock_args.follow_graph,
            keep_all_attributes=True,
            auto_detect_partition_join=not mock_args.no_auto_detect_partition_join,
            max_component_size=mock_args.max_component_size,
            partition_join_table=mock_args.partition_join_table,
            warn_no_partition_key=not mock_args.no_warn_partition_key,
            bucket_steps=mock_args.bucket_steps,
            add_constraints=None,
            remove_constraints_all=None,
            remove_constraints_add=None,
            skip_partition_key_joins=False,
            geometry_column=None,
            max_conditions_removed=mock_args.max_conditions_removed,
        )
        mock_push_to_outgoing.assert_called_once_with(
            [("SELECT DISTINCT t1.partition_key FROM test_table t1 WHERE t1.id = 1", "hash1")], "test_partition_key", "integer", cache_backend=None, size_priority=None, queue_priority=None
        )


class TestCacheOptimization:
    """Test cache optimization functionality."""

    def test_apply_cache_optimization_disabled(self, mock_args):
        """Test that optimization is not applied when disabled."""
        mock_args.enable_cache_optimization = False

        mock_cache_handler = Mock()

        query = "SELECT * FROM test WHERE id = 1"
        query_hash = "test_hash"
        partition_key = "test_partition"
        partition_datatype = "integer"

        optimized_query, was_optimized, stats = apply_cache_optimization(
            query, query_hash, partition_key, partition_datatype, mock_cache_handler, mock_args
        )

        assert optimized_query == query
        assert was_optimized is False
        assert stats["total_hashes"] == 0
        assert stats["cache_hits"] == 0
        assert stats["method_used"] is None

    @patch("partitioncache.population.get_partition_keys_lazy")
    def test_apply_cache_optimization_lazy_with_hits(self, mock_get_lazy, mock_args):
        """Test lazy optimization when cache hits are found."""
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = True
        mock_args.cache_optimization_method = "IN_SUBQUERY"
        mock_args.min_component_size = 2
        mock_args.follow_graph = True

        # Create a proper mock that will pass isinstance check
        from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy
        mock_cache_handler = Mock(spec=AbstractCacheHandler_Lazy)

        # Mock lazy intersection results
        lazy_subquery = "SELECT partition_key FROM cache_table WHERE hash IN ('h1', 'h2')"
        mock_get_lazy.return_value = (lazy_subquery, 5, 2)  # subquery, total_hashes, hits

        query = "SELECT * FROM test WHERE id = 1"
        query_hash = "test_hash"
        partition_key = "test_partition"
        partition_datatype = "integer"

        with patch("partitioncache.population.extend_query_with_partition_keys_lazy") as mock_extend:
            mock_extend.return_value = "SELECT * FROM test WHERE id = 1 AND test_partition IN (SELECT ...)"

            optimized_query, was_optimized, stats = apply_cache_optimization(
                query, query_hash, partition_key, partition_datatype, mock_cache_handler, mock_args
            )

        assert was_optimized is True
        assert stats["total_hashes"] == 5
        assert stats["cache_hits"] == 2
        assert stats["method_used"] == "IN_SUBQUERY"

        mock_extend.assert_called_once_with(
            query=query,
            lazy_subquery=lazy_subquery,
            partition_key=partition_key,
            method="IN_SUBQUERY",
            p0_alias=None,  # the key is joined on every table
            analyze_tmp_table=True,
            sql_dialect="sqlite",  # from --db-backend
            join_every_table=False,
            isolate_key_table_join=False,
            planner_collapse_limit=None,
            fold_key_subqueries=False,
            fold_column_resolver=None,
            partition_datatype=None,
        )

    @patch("partitioncache.population.get_partition_keys")
    def test_apply_cache_optimization_standard_with_hits(self, mock_get_keys, mock_args):
        """Test standard optimization when cache hits are found."""
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = False
        mock_args.cache_optimization_method = "IN"
        mock_args.min_cache_hits = 2
        mock_args.min_component_size = 2

        mock_cache_handler = Mock()

        # Mock standard intersection results
        partition_keys = {100, 200, 300}
        mock_get_keys.return_value = (partition_keys, 10, 3)  # keys, total_hashes, hits

        query = "SELECT * FROM test WHERE id = 1"
        query_hash = "test_hash"
        partition_key = "test_partition"
        partition_datatype = "integer"

        with patch("partitioncache.population.extend_query_with_partition_keys") as mock_extend:
            mock_extend.return_value = "SELECT * FROM test WHERE id = 1 AND test_partition IN (100, 200, 300)"

            optimized_query, was_optimized, stats = apply_cache_optimization(
                query, query_hash, partition_key, partition_datatype, mock_cache_handler, mock_args
            )

        assert was_optimized is True
        assert stats["total_hashes"] == 10
        assert stats["cache_hits"] == 3
        assert stats["method_used"] == "IN"

        mock_extend.assert_called_once_with(
            query=query,
            partition_keys=partition_keys,
            partition_key=partition_key,
            method="IN",
            p0_alias=None,  # the key is joined on every table
            analyze_tmp_table=True,
            sql_dialect="sqlite",  # from --db-backend
            join_every_table=False,
            isolate_key_table_join=False,
            planner_collapse_limit=None,
            fold_key_subqueries=False,
            fold_column_resolver=None,
        )

    @patch("partitioncache.population.get_partition_keys")
    def test_apply_cache_optimization_below_threshold(self, mock_get_keys, mock_args):
        """Test that optimization is not applied when hits are below threshold."""
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = False
        mock_args.min_cache_hits = 5
        mock_args.min_component_size = 2

        mock_cache_handler = Mock()

        # Mock intersection results with hits below threshold
        partition_keys = {100, 200}
        mock_get_keys.return_value = (partition_keys, 10, 2)  # keys, total_hashes, hits

        query = "SELECT * FROM test WHERE id = 1"
        query_hash = "test_hash"
        partition_key = "test_partition"
        partition_datatype = "integer"

        optimized_query, was_optimized, stats = apply_cache_optimization(
            query, query_hash, partition_key, partition_datatype, mock_cache_handler, mock_args
        )

        assert optimized_query == query
        assert was_optimized is False
        assert stats["total_hashes"] == 10
        assert stats["cache_hits"] == 2
        assert stats["method_used"] is None

    @patch("partitioncache.population.get_partition_keys_lazy")
    def test_apply_cache_optimization_exception_handling(self, mock_get_lazy, mock_args):
        """Test that exceptions are handled gracefully."""
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = True
        mock_args.min_component_size = 2
        mock_args.follow_graph = True

        # Create a proper mock that will pass isinstance check
        from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy
        mock_cache_handler = Mock(spec=AbstractCacheHandler_Lazy)

        # Mock exception
        mock_get_lazy.side_effect = Exception("Test error")

        query = "SELECT * FROM test WHERE id = 1"
        query_hash = "test_hash"
        partition_key = "test_partition"
        partition_datatype = "integer"

        optimized_query, was_optimized, stats = apply_cache_optimization(
            query, query_hash, partition_key, partition_datatype, mock_cache_handler, mock_args
        )

        assert optimized_query == query
        assert was_optimized is False
        assert stats["total_hashes"] == 0
        assert stats["cache_hits"] == 0
        assert stats["method_used"] is None

    @pytest.fixture
    def standard_args(self, mock_args):
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = False
        mock_args.cache_optimization_method = "IN"
        return mock_args

    @patch("partitioncache.population.extend_query_with_partition_keys")
    @patch("partitioncache.population.get_partition_keys")
    def test_key_limit_skips_large_intersection(self, mock_get_keys, mock_extend, standard_args):
        standard_args.max_restriction_keys = 3
        mock_get_keys.return_value = ({1, 2, 3, 4}, 6, 2)

        optimized_query, was_optimized, stats = apply_cache_optimization("SELECT 1", "h", "pk", "integer", Mock(), standard_args)

        assert optimized_query == "SELECT 1"
        assert was_optimized is False
        assert stats["cache_hits"] == 2
        assert stats["method_used"] is None
        mock_extend.assert_not_called()

    @patch("partitioncache.population.extend_query_with_partition_keys")
    @patch("partitioncache.population.get_partition_keys")
    def test_key_limit_allows_small_intersection(self, mock_get_keys, mock_extend, standard_args):
        standard_args.max_restriction_keys = 3
        mock_get_keys.return_value = ({1, 2, 3}, 6, 2)
        mock_extend.return_value = "SELECT 1 AND pk IN (1, 2, 3)"

        optimized_query, was_optimized, _ = apply_cache_optimization("SELECT 1", "h", "pk", "integer", Mock(), standard_args)

        assert was_optimized is True
        assert optimized_query == "SELECT 1 AND pk IN (1, 2, 3)"

    @patch("partitioncache.population.extend_query_with_partition_keys")
    @patch("partitioncache.population.get_partition_keys_lazy")
    @patch("partitioncache.population.get_partition_keys")
    def test_key_limit_uses_standard_path_for_lazy_handlers(self, mock_get_keys, mock_get_lazy, mock_extend, standard_args):
        """The lazy path never sees the key count, so a key limit switches to the materializing path."""
        from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy

        standard_args.prefer_lazy_optimization = True
        standard_args.cache_optimization_method = "IN_SUBQUERY"
        standard_args.max_restriction_keys = 10
        mock_get_keys.return_value = ({1, 2}, 6, 2)
        mock_extend.return_value = "restricted"

        _, was_optimized, stats = apply_cache_optimization("SELECT 1", "h", "pk", "integer", Mock(spec=AbstractCacheHandler_Lazy), standard_args)

        assert was_optimized is True
        mock_get_lazy.assert_not_called()
        # IN_SUBQUERY exists only for the lazy path
        assert stats["method_used"] == "IN"
        assert mock_extend.call_args.kwargs["method"] == "IN"


class TestVariantOrder:
    """The monitor queues the variants of a query smallest first."""

    @patch("partitioncache.cli.monitor_cache_queue.exit_event")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue_blocking")
    @patch("partitioncache.cli.monitor_cache_queue.pop_from_original_query_queue")
    @patch("partitioncache.cli.monitor_cache_queue.generate_all_query_hash_pairs")
    @patch("partitioncache.cli.monitor_cache_queue.push_to_query_fragment_queue")
    def test_variants_pushed_smallest_first(self, mock_push, mock_generate, mock_pop, mock_pop_blocking, mock_exit_event, mock_args, mock_env):
        import partitioncache.cli.monitor_cache_queue as mcq_module

        mock_exit_event.is_set.side_effect = [False, True]
        mock_pop_blocking.return_value = ("SELECT * FROM a", "pk", "integer")
        large = ("SELECT DISTINCT t1.pk FROM a AS t1, b AS t2 WHERE t1.pk = t2.pk AND t2.x = 1", "large")
        small = ("SELECT DISTINCT t1.pk FROM a AS t1 WHERE t1.x = 1", "small")
        mock_generate.return_value = [large, small]

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = mock_args
        try:
            query_fragment_processor(mock_args, (None, None, None))
        finally:
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

        assert mock_push.call_args.args[0] == [small, large]

    @patch("partitioncache.population.extend_query_with_partition_keys")
    @patch("partitioncache.population.get_partition_keys")
    def test_restriction_uses_the_dialect_of_the_db_backend(self, mock_get_keys, mock_extend, mock_args):
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = False
        mock_args.cache_optimization_method = "IN"
        mock_args.db_backend = "mysql"
        mock_get_keys.return_value = ({"a\\", "b"}, 4, 2)
        apply_cache_optimization("SELECT 1", "h", "pk", "text", Mock(), mock_args)
        assert mock_extend.call_args.kwargs["sql_dialect"] == "mysql"


@pytest.fixture
def duckdb_cache():
    """A real cache handler whose status lives in a queries table row, like the PostgreSQL handlers."""
    pytest.importorskip("duckdb")
    from partitioncache.cache_handler.duckdb_bit import DuckDBBitCacheHandler

    handler = DuckDBBitCacheHandler(":memory:", table_prefix="observer", bitsize=64)
    handler.register_partition_key("pk", "integer")
    try:
        yield handler
    finally:
        handler.close()


class TestTerminalStatusOfNewVariants:
    """A variant that timed out or exceeded --limit gets a status row and is not run again when it is queued again."""

    VARIANT = ("SELECT x FROM t", "new_variant", "pk", "integer", None)

    def _run(self, cache, args, db):
        import partitioncache.cli.monitor_cache_queue as mcq_module

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = args
        try:
            with patch("partitioncache.cli.monitor_cache_queue.get_cache_handler", return_value=cache):
                with patch("partitioncache.cli.monitor_cache_queue.get_db_handler", return_value=db):
                    return run_and_store_query(*self.VARIANT[:4])
        finally:
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

    def _requeue(self, cache, args):
        """Pop the variant once in fragment_executor and return the mock that stands in for its execution."""
        import partitioncache.cli.monitor_cache_queue as mcq_module

        calls = [0]

        def stop_after_a_few_rounds():
            calls[0] += 1
            return calls[0] > 3

        original_args = getattr(mcq_module, "args", None)
        mcq_module.args = args
        try:
            with (
                patch("partitioncache.cli.monitor_cache_queue.exit_event") as exit_event,
                patch("partitioncache.cli.monitor_cache_queue.pop_from_query_fragment_queue", side_effect=[self.VARIANT, None, None]),
                patch("partitioncache.cli.monitor_cache_queue.pop_from_query_fragment_queue_blocking", side_effect=[self.VARIANT, None, None]),
                patch("partitioncache.cli.monitor_cache_queue.get_cache_handler", return_value=cache),
                patch("partitioncache.cli.monitor_cache_queue.get_queue_lengths", return_value={"original_query_queue": 0, "query_fragment_queue": 1}),
                patch("partitioncache.cli.monitor_cache_queue.run_and_store_query", return_value=True) as run,
            ):
                exit_event.is_set.side_effect = stop_after_a_few_rounds
                fragment_executor()
            return run
        finally:
            mcq_module.active_futures.clear()
            if original_args is not None:
                mcq_module.args = original_args
            else:
                delattr(mcq_module, "args")

    def test_limit_of_a_new_variant_is_recorded_and_not_run_again(self, duckdb_cache, mock_args):
        mock_args.limit = 2
        db = Mock()
        db.execute.return_value = [1, 2, 3]

        assert self._run(duckdb_cache, mock_args, db) is True

        assert duckdb_cache.get_query_status("new_variant", "pk") == "limit"
        assert duckdb_cache.get_query("new_variant", "pk") == "SELECT x FROM t"
        assert duckdb_cache.get("new_variant", "pk") is None
        self._requeue(duckdb_cache, mock_args).assert_not_called()

    def test_timeout_of_a_new_variant_is_recorded_and_not_run_again(self, duckdb_cache, mock_args):
        import psycopg

        mock_args.long_running_query_timeout = "5"
        db = Mock()
        db.execute.side_effect = psycopg.OperationalError("canceling statement due to statement timeout")

        assert self._run(duckdb_cache, mock_args, db) is True

        assert duckdb_cache.get_query_status("new_variant", "pk") == "timeout"
        assert duckdb_cache.get_query("new_variant", "pk") == "SELECT x FROM t"
        self._requeue(duckdb_cache, mock_args).assert_not_called()

    @pytest.mark.parametrize("status", ["timeout", "failed", "limit"])
    def test_force_recalculate_runs_a_variant_with_a_terminal_status(self, duckdb_cache, mock_args, status):
        duckdb_cache.set_query_status("new_variant", "pk", status, query="SELECT x FROM t")
        mock_args.force_recalculate = True

        self._requeue(duckdb_cache, mock_args).assert_called_once_with(*self.VARIANT)

    def test_a_variant_without_status_is_run(self, duckdb_cache, mock_args):
        self._requeue(duckdb_cache, mock_args).assert_called_once_with(*self.VARIANT)

    @patch("partitioncache.cli.monitor_cache_queue.get_cache_handler")
    @patch("partitioncache.cli.monitor_cache_queue.get_db_handler")
    def test_limit_disables_lazy_insertion(self, mock_get_db, mock_get_cache, mock_args):
        """Lazy insertion stores the result uncounted, so with --limit the result is fetched and counted."""
        mock_args.limit = 2
        mock_cache = Mock()
        mock_get_cache.return_value = mock_cache
        mock_db = Mock()
        mock_db.execute.return_value = [1, 2, 3]
        mock_get_db.return_value = mock_db

        assert self._run(mock_cache, mock_args, mock_db) is True

        mock_cache.set_entry_lazy.assert_not_called()
        mock_cache.set_cache.assert_not_called()
        mock_cache.set_query_status.assert_called_once_with("new_variant", "pk", "limit", query="SELECT x FROM t")


class DictIntersectCache:
    """The handler methods get_partition_keys uses, backed by a dict of key sets."""

    def __init__(self):
        self.entries: dict[str, set] = {}

    def get_intersected(self, keys, partition_key="partition_key"):
        present = [self.entries[k] for k in keys if k in self.entries]
        if not present:
            return None, 0
        return set.intersection(*present), len(present)


class TestLookupUsesDecompositionSettings:
    """The lookup of a fragment generates its sub-variants with the settings the decomposition used."""

    TIME_JOIN = "SELECT a.pk FROM a, b WHERE a.x = 1 AND b.y = 1 AND b.t >= a.t AND b.t <= a.t + 10"
    B_ONLY = "SELECT b.pk FROM b WHERE b.y = 1"

    @pytest.fixture
    def args(self, mock_args):
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = False
        mock_args.no_warn_partition_key = True
        mock_args.max_conditions_removed = None
        mock_args.grid_cell_size = None
        mock_args.skip_partition_key_joins = ["pk"]  # rows of a and b are related by time, not by the key
        return mock_args

    @pytest.fixture
    def conn(self):
        import sqlite3

        conn = sqlite3.connect(":memory:")
        conn.executescript(
            "CREATE TABLE a (pk INTEGER, t INTEGER, x INTEGER); CREATE TABLE b (pk INTEGER, t INTEGER, y INTEGER);"
            "INSERT INTO a VALUES (1, 0, 1), (2, 100, 1); INSERT INTO b VALUES (2, 5, 1), (3, 105, 1);"
        )
        yield conn
        conn.close()

    def test_restriction_keeps_the_keys_of_a_fragment_without_key_joins(self, args, conn):
        """Looked up with skip_partition_key_joins=False, the fragment hit the entry of 'b alone', keyed by b.pk."""
        from partitioncache.cli.monitor_cache_queue import variant_settings
        from partitioncache.query_processor import generate_all_query_hash_pairs, order_variants_for_population

        settings = variant_settings(args, (None, None, None), "pk", "integer")
        cache = DictIntersectCache()
        for query in (self.B_ONLY, self.TIME_JOIN):
            for variant, variant_hash in order_variants_for_population(generate_all_query_hash_pairs(query, "pk", warn_no_partition_key=False, **settings)):
                if variant_hash in cache.entries:
                    continue
                to_run, _, _ = apply_cache_optimization(variant, variant_hash, "pk", "integer", cache, args)
                cache.entries[variant_hash] = {row[0] for row in conn.execute(to_run)}
                assert cache.entries[variant_hash] == {row[0] for row in conn.execute(variant)}, variant

    def test_added_constraints_do_not_restrict_unconstrained_fragments(self, args):
        """Looked up with add_constraints, a fragment hit its own constrained variant, a subset of its keys."""
        import sqlite3

        import partitioncache.cli.monitor_cache_queue as mcq_module
        from partitioncache.query_processor import generate_all_query_hash_pairs, order_variants_for_population

        args.skip_partition_key_joins = []
        conn = sqlite3.connect(":memory:")
        conn.execute("CREATE TABLE pts (id INTEGER, pk INTEGER, kind TEXT, size INTEGER, x REAL)")
        rows = [(i, i % 9, "ab"[i % 2], 1 + i % 5, (i * 7 % 13) / 2) for i in range(120)]
        conn.executemany("INSERT INTO pts VALUES (?, ?, ?, ?, ?)", rows)
        query = "SELECT a.id FROM pts AS a, pts AS b WHERE a.pk = b.pk AND a.kind = 'a' AND b.kind = 'b' AND a.size >= 2 AND ABS(a.x - b.x) < 1.6"
        constraints = ({"pts": "size = 4"}, None, None)
        cache = DictIntersectCache()
        with patch.object(mcq_module, "constraint_args", constraints):
            settings = mcq_module.variant_settings(args, constraints, "id", "integer")
            pairs = order_variants_for_population(generate_all_query_hash_pairs(query, "id", warn_no_partition_key=False, **settings))
            for variant, variant_hash in pairs:
                to_run, _, _ = apply_cache_optimization(variant, variant_hash, "id", "integer", cache, args)
                cache.entries[variant_hash] = {row[0] for row in conn.execute(to_run)}
        assert any("size = 4" in variant for variant, _ in pairs)
        for variant, variant_hash in pairs:
            assert cache.entries[variant_hash] == {row[0] for row in conn.execute(variant)}, variant

    @patch("partitioncache.population.get_partition_keys_lazy")
    @patch("partitioncache.population.get_partition_keys")
    def test_both_lookups_get_the_decomposition_settings(self, mock_get_keys, mock_get_lazy, args):
        import partitioncache.cli.monitor_cache_queue as mcq_module
        from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy
        from partitioncache.population import lookup_settings

        args.bucket_steps = {"distance": 1.0}
        args.max_component_size = 5
        mock_get_keys.return_value = (None, 3, 0)
        mock_get_lazy.return_value = (None, 3, 0)
        constraints = ({"a": "a.z = 1"}, ["w"], None)
        with patch.object(mcq_module, "constraint_args", constraints):
            expected = lookup_settings(mcq_module.variant_settings(args, constraints, "pk", "integer"))
            apply_cache_optimization(TestRestrictionTarget.FRAGMENT, "h", "pk", "integer", Mock(), args)
            args.prefer_lazy_optimization = True
            apply_cache_optimization(TestRestrictionTarget.FRAGMENT, "h", "pk", "integer", Mock(spec=AbstractCacheHandler_Lazy), args)

        for mock in (mock_get_keys, mock_get_lazy):
            kwargs = mock.call_args.kwargs
            assert {name: kwargs[name] for name in expected} == expected
            assert kwargs["skip_partition_key_joins"] is True and kwargs["bucket_steps"] == {"distance": 1.0}
            assert kwargs["remove_constraints_all"] == ["w"] and kwargs["keep_all_attributes"] is True
            assert "max_component_size" not in kwargs and "add_constraints" not in kwargs


class TestRestrictionTarget:
    """Without key joins only the table whose key a fragment selects is restricted; with them nothing changes."""

    FRAGMENT = "SELECT DISTINCT t1.pk FROM a AS t1, b AS t2 WHERE t1.t <= t2.t AND t1.x = 1 AND t2.t <= t1.t + 10 AND t2.y = 1"

    @pytest.fixture
    def args(self, mock_args):
        mock_args.enable_cache_optimization = True
        mock_args.disable_cache_optimization = False
        mock_args.prefer_lazy_optimization = False
        mock_args.cache_optimization_method = "TMP_TABLE_JOIN"
        mock_args.max_conditions_removed = None
        mock_args.grid_cell_size = None
        mock_args.db_backend = "postgresql"
        return mock_args

    def test_tmp_table_join_keeps_the_keys_of_a_fragment_without_key_joins(self, args):
        """Joined to b as well, the keys {1, 2} (correct) removed b's row of bucket 3, and with it key 2."""
        import re
        import sqlite3

        args.skip_partition_key_joins = ["pk"]
        cache = DictIntersectCache()
        with patch("partitioncache.population.get_partition_keys", return_value=({1, 2}, 3, 2)):
            restricted, was_optimized, _ = apply_cache_optimization(self.FRAGMENT, "h", "pk", "integer", cache, args)

        assert was_optimized and "tmp_t2" not in restricted
        conn = sqlite3.connect(":memory:")
        conn.executescript(
            "CREATE TABLE a (pk INTEGER, t INTEGER, x INTEGER); CREATE TABLE b (pk INTEGER, t INTEGER, y INTEGER);"
            "INSERT INTO a VALUES (1, 0, 1), (2, 100, 1); INSERT INTO b VALUES (2, 5, 1), (3, 105, 1);"
        )
        table = re.search(r"tmp_cache_keys_\d+", restricted).group(0)  # type: ignore[union-attr]
        conn.execute(f"CREATE TEMP TABLE {table} (partition_key INTEGER)")
        conn.executemany(f"INSERT INTO {table} VALUES (?)", [(1,), (2,)])
        select = restricted[restricted.rindex("SELECT DISTINCT") :]
        assert {row[0] for row in conn.execute(select)} == {row[0] for row in conn.execute(self.FRAGMENT)} == {1, 2}

    @patch("partitioncache.population.extend_query_with_partition_keys_lazy", return_value="restricted")
    @patch("partitioncache.population.get_partition_keys_lazy", return_value=("SELECT 1", 3, 2))
    def test_lazy_path_restricts_the_key_alias_too(self, mock_get_lazy, mock_extend, args):
        from partitioncache.cache_handler.abstract import AbstractCacheHandler_Lazy

        args.skip_partition_key_joins = ["pk"]
        args.prefer_lazy_optimization = True
        apply_cache_optimization(self.FRAGMENT, "h", "pk", "integer", Mock(spec=AbstractCacheHandler_Lazy), args)
        assert mock_extend.call_args.kwargs["p0_alias"] == "t1"

    @patch("partitioncache.population.extend_query_with_partition_keys", return_value="restricted")
    @patch("partitioncache.population.get_partition_keys", return_value=({1, 2}, 3, 2))
    def test_keys_joined_on_every_table_keep_the_previous_restriction(self, mock_get_keys, mock_extend, args):
        args.skip_partition_key_joins = []
        apply_cache_optimization(self.FRAGMENT, "h", "pk", "integer", Mock(), args)
        assert mock_extend.call_args.kwargs["p0_alias"] is None

    @patch("partitioncache.population.get_partition_keys")
    def test_fragment_without_a_qualified_key_is_not_restricted(self, mock_get_keys, args):
        args.skip_partition_key_joins = ["pk"]
        query, was_optimized, _ = apply_cache_optimization("SELECT DISTINCT pk FROM a WHERE x = 1", "h", "pk", "integer", Mock(), args)
        assert (query, was_optimized) == ("SELECT DISTINCT pk FROM a WHERE x = 1", False)
        mock_get_keys.assert_not_called()
