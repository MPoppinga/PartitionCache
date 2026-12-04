"""
Common CLI argument definitions and utilities for PartitionCache CLI tools.

This module provides reusable argument groups and utilities to ensure
consistency across all CLI tools and reduce code duplication.
"""

import argparse
import functools
import ipaddress
import json
import os
import re
import socket
import sys
from logging import getLogger
from pathlib import Path
from typing import Any

import dotenv

logger = getLogger("PartitionCache")

_DURATION_PATTERN = re.compile(r"^(\d+)\s*([smhdSMHD]?)$")


def parse_duration_to_seconds(value: str | int, arg_name: str = "duration") -> int:
    """
    Parse a duration value into seconds.

    Accepted formats:
    - Integer seconds: 30
    - String seconds: "30" / "30s"
    - Minutes: "5m"
    - Hours: "2h"
    - Days: "1d"
    """
    if isinstance(value, int):
        if value < 0:
            raise ValueError(f"{arg_name} must be >= 0")
        return value

    value_str = str(value).strip()
    match = _DURATION_PATTERN.match(value_str)
    if not match:
        raise ValueError(f"Invalid {arg_name} '{value}'. Use formats like 30, 30s, 5m, 2h, 1d.")

    amount = int(match.group(1))
    unit = (match.group(2) or "s").lower()
    factor = {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]
    return amount * factor


def add_database_args(parser: argparse.ArgumentParser, include_sqlite: bool = True) -> None:
    """
    Add common database connection arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
        include_sqlite: Whether to include SQLite in backend choices
    """
    db_group = parser.add_argument_group("database connection")

    # Database backend selection
    backend_choices = ["postgresql", "mysql"]
    if include_sqlite:
        backend_choices.append("sqlite")

    db_group.add_argument("--db-backend", type=str, default="postgresql", choices=backend_choices, help="Database backend to use (default: postgresql)")

    # Database name/path
    db_group.add_argument("--db-name", type=str, help="Database name (if not specified, uses DB_NAME environment variable)")

    if include_sqlite:
        db_group.add_argument("--db-dir", type=str, default="data/test_db.sqlite", help="Database directory/path for SQLite (default: data/test_db.sqlite)")


def add_cache_args(parser: argparse.ArgumentParser, require_partition_key: bool = False) -> None:
    """
    Add common cache-related arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
        require_partition_key: Whether partition key is required
    """
    cache_group = parser.add_argument_group("cache configuration")

    cache_group.add_argument("--cache-backend", type=str, help="Cache backend to use (if not specified, uses CACHE_BACKEND environment variable)")

    cache_group.add_argument("--partition-key", type=str, required=require_partition_key, help="Name of the partition key column")

    cache_group.add_argument(
        "--partition-datatype",
        type=str,
        choices=["integer", "float", "text", "timestamp", "geometry"],
        help="Datatype of the partition key (if not specified, will be inferred)",
    )

    cache_group.add_argument(
        "--bitsize",
        type=int,
        help="Bitsize for bit cache handlers (default: uses handler default or environment variable)",
    )


def add_spatial_args(parser: argparse.ArgumentParser, include_buffer_distance: bool = True) -> None:
    """
    Add spatial configuration arguments for H3/BBox cache handlers.

    Args:
        parser: The ArgumentParser to add arguments to
        include_buffer_distance: Whether to include --buffer-distance argument.
            Set to False for commands that only populate cache (e.g. pcache-add),
            since buffer distance is a read-time concern for apply_cache only.
    """
    spatial_group = parser.add_argument_group("spatial configuration")

    spatial_group.add_argument(
        "--geometry-column",
        type=str,
        default=os.getenv("PARTITION_CACHE_GEOMETRY_COLUMN", None),
        help="Geometry column name for spatial partition types (geometry). "
        "If not specified, uses the cache handler's configured geometry column.",
    )

    if include_buffer_distance:
        spatial_group.add_argument(
            "--buffer-distance",
            type=float,
            default=float(os.environ["PARTITION_CACHE_BUFFER_DISTANCE"]) if os.getenv("PARTITION_CACHE_BUFFER_DISTANCE") else None,
            help="Buffer distance in meters for spatial cache application. "
            "If not set, auto-derived from ST_DWithin distances in the query.",
        )


def parse_grid_cell_sizes(value: str) -> dict[str, float]:
    """Parse --grid-cell-size: comma-separated KEY=SIZE pairs, e.g. ``cell200=200,cell400=400``."""
    sizes: dict[str, float] = {}
    for part in (p.strip() for p in value.split(",") if p.strip()):
        key, sep, raw = part.partition("=")
        try:
            size = float(raw)
        except ValueError:
            size = -1.0
        if not sep or not key.strip() or size <= 0:
            raise argparse.ArgumentTypeError(f"expected KEY=SIZE with a positive size, got {part!r}")
        sizes[key.strip()] = size
    return sizes


def add_grid_args(parser: argparse.ArgumentParser) -> None:
    """Add --grid-cell-size: which partition keys are grid-cell spatial keys (``partitioncache.spatial_grid``)."""
    env = os.getenv("PARTITION_CACHE_GRID_CELL_SIZES", "")
    parser.add_argument_group("grid-cell spatial keys").add_argument(
        "--grid-cell-size",
        type=parse_grid_cell_sizes,
        default=parse_grid_cell_sizes(env) if env else {},
        metavar="KEY=SIZE[,KEY=SIZE]",
        help="Partition keys that hold grid cells of the geometry column, with their cell size in the SRID's units. "
        "Fragments then select cells (integer datatype, sparse-set backends only); lookups must use the same size "
        "(default: none or PARTITION_CACHE_GRID_CELL_SIZES)",
    )


def grid_cell_size_for(args: argparse.Namespace, partition_key: str) -> float | None:
    """The grid cell size configured for ``partition_key``, or None if it is not a grid key."""
    sizes = getattr(args, "grid_cell_size", None)
    if not isinstance(sizes, dict):
        return None
    size = sizes.get(partition_key)
    return float(size) if size is not None else None


def check_grid_key(partition_key: str, datatype: str, cache_backend: str | None) -> str | None:
    """Why a grid key cannot use this datatype or backend, or None if it can."""
    if datatype != "integer":
        return f"grid key '{partition_key}' needs --partition-datatype integer, got '{datatype}'"
    if cache_backend and cache_backend.endswith("_bit"):
        return f"grid key '{partition_key}' cannot use the bit backend '{cache_backend}': cells exceed any useful bitsize"
    return None


def add_environment_args(parser: argparse.ArgumentParser) -> None:
    """
    Add environment file loading arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
    """
    env_group = parser.add_argument_group("environment")

    env_group.add_argument(
        "--env-file",
        "--env",  # Alias for backward compatibility
        dest="env_file",
        type=str,
        default=".env",
        help="Path to environment file with configuration (default: .env)",
    )


class _EnvFileArgumentError(Exception):
    pass


class _EnvFileParser(argparse.ArgumentParser):
    """Reads only --env-file; its errors are left to the tool's own parser."""

    def error(self, message: str):  # type: ignore[override]
        raise _EnvFileArgumentError(message)


def load_env_file_before_parsing(argv: list[str] | None = None) -> None:
    """Load the file of --env-file / --env (default: .env) into the environment before a tool builds its parser.

    Argument defaults such as those of add_variant_generation_args are read from the environment while the parser is
    built, so a variable that stands only in the env file must be in os.environ by then. Variables that are already
    set keep their values (python-dotenv's default, as for the connection variables); a command-line flag still wins
    over both. A missing file is reported later by load_environment_with_validation.

    Args:
        argv: The command-line arguments without the program name (default: sys.argv[1:]).
    """
    pre_parser = _EnvFileParser(add_help=False)
    add_environment_args(pre_parser)
    try:
        known, _ = pre_parser.parse_known_args(sys.argv[1:] if argv is None else argv)
    except _EnvFileArgumentError:
        return
    if Path(known.env_file).exists():
        dotenv.load_dotenv(known.env_file)


def add_queue_args(parser: argparse.ArgumentParser) -> None:
    """
    Add queue-related arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
    """
    queue_group = parser.add_argument_group("queue configuration")

    queue_group.add_argument(
        "--queue-provider",
        type=str,
        choices=["postgresql", "redis"],
        help="Queue provider to use (if not specified, uses QUERY_QUEUE_PROVIDER environment variable)",
    )
    add_queue_priority_args(queue_group)


def add_queue_priority_args(group: argparse.ArgumentParser | argparse._ArgumentGroup) -> None:
    """Add --queue-priority and its alias --size-priority / --no-size-priority (unset: the environment, see check_queue_priority_args)."""
    from partitioncache.queue_handler.size_priority import QUEUE_PRIORITIES

    group.add_argument(
        "--queue-priority",
        choices=QUEUE_PRIORITIES,
        default=None,
        help="Which query variants of all queued queries the PostgreSQL variant queue pops first: smallest_first (a new "
        "variant gets priority 10 - its tables), largest_first (its tables) or none (1); a re-push adds 1. Use one setting "
        "for all clients of a queue (default: QUERY_QUEUE_PRIORITY, then QUERY_QUEUE_SIZE_PRIORITY, else smallest_first)",
    )
    group.add_argument(
        "--size-priority",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Alias: --size-priority is --queue-priority smallest_first, --no-size-priority is --queue-priority none",
    )


def add_population_form_args(group: argparse.ArgumentParser | argparse._ArgumentGroup) -> None:
    """Add --population-form (unset: PARTITION_CACHE_POPULATION_FORM, default distinct) and --population-key-unique."""
    from partitioncache.query_processor import POPULATION_FORMS  # here: other CLIs load this module without the query processor

    group.add_argument(
        "--population-form",
        choices=list(POPULATION_FORMS),
        default=os.getenv("PARTITION_CACHE_POPULATION_FORM", "distinct"),
        help="The text a query variant is executed in: distinct (default, the variant as it is) or exists (PostgreSQL: a variant "
        "that joins a partition-join table runs as SELECT DISTINCT p1.<key> FROM <partition-join table> AS p1 WHERE EXISTS "
        "(...)). The hash, the lookup and the stored query text stay those of the variant (default: distinct, or "
        "PARTITION_CACHE_POPULATION_FORM)",
    )
    group.add_argument(
        "--population-key-unique",
        action="store_true",
        default=False,
        help="With --population-form exists: the partition-join table holds each key once, so the outer DISTINCT is dropped",
    )


def check_population_form_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Refuse a population form from PARTITION_CACHE_POPULATION_FORM that argparse did not check, and --population-key-unique without exists."""
    from partitioncache.query_processor import POPULATION_FORMS

    if args.population_form not in POPULATION_FORMS:
        parser.error(f"--population-form (or PARTITION_CACHE_POPULATION_FORM) must be one of {', '.join(POPULATION_FORMS)}, not {args.population_form!r}")
    if args.population_key_unique and args.population_form != "exists":
        parser.error("--population-key-unique needs --population-form exists")


def check_queue_priority_args(parser: argparse.ArgumentParser, args: argparse.Namespace) -> None:
    """Refuse a --queue-priority that contradicts --size-priority, and a wrong or contradicting queue priority environment.

    Call it after the environment is loaded: with neither option given, QUERY_QUEUE_PRIORITY and QUERY_QUEUE_SIZE_PRIORITY
    are checked.
    """
    from partitioncache.queue_handler.size_priority import resolve_queue_priority

    try:
        resolve_queue_priority(args.queue_priority, args.size_priority)
    except ValueError as e:
        parser.error(str(e))


def add_verbosity_args(parser: argparse.ArgumentParser) -> None:
    """
    Add verbosity control arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
    """
    verbosity_group = parser.add_argument_group("verbosity options")

    verbosity_group.add_argument("--quiet", "-q", action="store_true", help="Suppress status messages (only output data/results)")

    verbosity_group.add_argument("--verbose", "-v", action="store_true", help="Show detailed status and progress messages")


def add_output_args(parser: argparse.ArgumentParser) -> None:
    """
    Add output formatting arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
    """
    output_group = parser.add_argument_group("output options")

    output_group.add_argument(
        "--output-format",
        choices=["list", "json", "lines"],
        default="list",
        help="Output format: list (comma-separated), json (JSON array), lines (one per line)",
    )

    output_group.add_argument("--output-file", type=str, help="Write output to file instead of console")


def configure_logging(args: argparse.Namespace) -> None:
    """
    Configure logging based on verbosity arguments.

    Args:
        args: Parsed command line arguments with quiet/verbose flags
    """
    import logging

    logger = getLogger("PartitionCache")

    # Remove existing handlers to avoid duplication
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)

    # Configure based on verbosity
    if getattr(args, "quiet", False):
        logger.setLevel(logging.WARNING)  # Only warnings and errors
    elif getattr(args, "verbose", False):
        logger.setLevel(logging.DEBUG)  # All messages including debug
    else:
        logger.setLevel(logging.INFO)  # Default: info, warnings, errors

    # Always send logging to stderr
    handler = logging.StreamHandler(sys.stderr)

    # Custom formatter that only shows level prefix for WARNING and ERROR
    class SelectiveLevelFormatter(logging.Formatter):
        def format(self, record):
            if record.levelno >= logging.WARNING:
                return f"{record.levelname}: {record.getMessage()}"
            else:
                return record.getMessage()

    handler.setFormatter(SelectiveLevelFormatter())
    logger.addHandler(handler)


def load_environment_with_validation(env_file: str, required_vars: list[str] | None = None) -> dict[str, str]:
    """
    Load environment variables from file with validation.

    Args:
        env_file: Path to environment file
        required_vars: List of required environment variable names

    Returns:
        Dictionary of loaded environment variables

    Raises:
        SystemExit: If required variables are missing
    """
    # Load environment file if it exists
    env_path = Path(env_file)
    logger = getLogger("PartitionCache")

    if env_path.exists():
        dotenv.load_dotenv(env_file)
        logger.debug(f"Loaded environment from {env_file}")
    elif env_file != ".env":  # Only warn if user explicitly specified a file
        logger.warning(f"Environment file {env_file} not found")

    # Validate required variables
    if required_vars:
        missing_vars = [var for var in required_vars if not os.getenv(var)]
        if missing_vars:
            logger.error(f"Missing required environment variables: {', '.join(missing_vars)}")
            logger.error("Please set these variables in your environment or .env file")
            sys.exit(1)

    # Return current environment
    return dict(os.environ)


def parse_variant_generation_json_args(args: argparse.Namespace) -> tuple[dict[str, str] | None, list[str] | None, list[str] | None]:
    """
    Parse JSON string arguments for constraint modifications.

    Args:
        args: Parsed command line arguments

    Returns:
        Tuple containing (add_constraints, remove_constraints_all, remove_constraints_add)
    """
    add_constraints = None
    remove_constraints_all = None
    remove_constraints_add = None

    # Parse add_constraints
    if args.add_constraints:
        try:
            add_constraints = json.loads(args.add_constraints)
            if not isinstance(add_constraints, dict):
                raise ValueError("add_constraints must be a JSON object/dict")
            # Validate dict values are strings
            for table, constraint in add_constraints.items():
                if not isinstance(table, str) or not isinstance(constraint, str):
                    raise ValueError("add_constraints entries must be string table names mapping to string constraints")
        except (json.JSONDecodeError, ValueError) as e:
            logger.error(f"Failed to parse --add-constraints: {e}")
            logger.error("Expected format: --add-constraints '{{\"table_name\": \"constraint_condition\"}}'")
            sys.exit(1)

    # Parse remove_constraints_all
    if args.remove_constraints_all:
        try:
            remove_constraints_all = json.loads(args.remove_constraints_all)
            if not isinstance(remove_constraints_all, list):
                raise ValueError("remove_constraints_all must be a JSON array/list")
            # Validate all elements are strings
            for item in remove_constraints_all:
                if not isinstance(item, str):
                    raise ValueError("All elements in remove_constraints_all must be strings")
        except (json.JSONDecodeError, ValueError) as e:
            logger.error(f"Failed to parse --remove-constraints-all: {e}")
            logger.error("Expected format: --remove-constraints-all '[\"attr1\", \"attr2\"]'")
            sys.exit(1)

    # Parse remove_constraints_add
    if args.remove_constraints_add:
        try:
            remove_constraints_add = json.loads(args.remove_constraints_add)
            if not isinstance(remove_constraints_add, list):
                raise ValueError("remove_constraints_add must be a JSON array/list")
            # Validate all elements are strings
            for item in remove_constraints_add:
                if not isinstance(item, str):
                    raise ValueError("All elements in remove_constraints_add must be strings")
        except (json.JSONDecodeError, ValueError) as e:
            logger.error(f"Failed to parse --remove-constraints-add: {e}")
            logger.error("Expected format: --remove-constraints-add '[\"attr1\", \"attr2\"]'")
            sys.exit(1)

    return add_constraints, remove_constraints_all, remove_constraints_add


def parse_bucket_steps(value: str) -> float | dict[str, float] | list[float | dict[str, float]]:
    """Parse --bucket-steps: a number, a JSON dict {pattern: step}, or a JSON list of numbers and such dicts."""
    try:
        return float(value)
    except ValueError:
        pass
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as e:
        raise argparse.ArgumentTypeError(f"bucket steps must be a number, a JSON dict or a JSON list: {value!r}") from e

    def level(item: Any) -> float | dict[str, float]:
        if isinstance(item, bool):
            raise argparse.ArgumentTypeError(f"invalid bucket step: {item!r}")
        if isinstance(item, int | float):
            return float(item)
        if isinstance(item, dict) and all(isinstance(k, str) and isinstance(v, int | float) and not isinstance(v, bool) for k, v in item.items()):
            return {k: float(v) for k, v in item.items()}
        raise argparse.ArgumentTypeError(f"invalid bucket step: {item!r}")

    if isinstance(parsed, list):
        return [level(item) for item in parsed]
    return level(parsed)


def add_variant_generation_args(parser: argparse.ArgumentParser) -> None:
    """
    Add common variant generation arguments to an ArgumentParser.

    Args:
        parser: The ArgumentParser to add arguments to
    """
    variant_group = parser.add_argument_group("variant generation configuration")
    variant_group.add_argument(
        "--min-component-size",
        type=int,
        default=int(os.getenv("PARTITION_CACHE_MIN_COMPONENT_SIZE", "1")),
        help="Minimum number of tables in query variants (connected components) (default: 1 or PARTITION_CACHE_MIN_COMPONENT_SIZE)",
    )
    variant_group.add_argument(
        "--follow-graph",
        type=lambda x: x.lower() in ("true", "1", "yes"),
        default=os.getenv("PARTITION_CACHE_FOLLOW_GRAPH", "true").lower() in ("true", "1", "yes"),
        help="Only generate variants from tables forming connected subgraphs via multi-table predicates like distance conditions or non-equijoin conditions (default: True or PARTITION_CACHE_FOLLOW_GRAPH)",
    )
    variant_group.add_argument(
        "--no-auto-detect-partition-join",
        action="store_true",
        default=os.getenv("PARTITION_CACHE_NO_AUTO_DETECT_PARTITION_JOIN", os.getenv("PARTITION_CACHE_NO_AUTO_DETECT_STAR_JOIN", "false")).lower() in ("true", "1", "yes"),
        help="Disable automatic partition-join table detection based on query pattern (default: False or PARTITION_CACHE_NO_AUTO_DETECT_PARTITION_JOIN)",
    )
    variant_group.add_argument(
        "--partition-join-table",
        type=str,
        default=os.getenv("PARTITION_CACHE_PARTITION_JOIN_TABLE", os.getenv("PARTITION_CACHE_STAR_JOIN_TABLE", None)),
        help="Explicitly specify partition-join table alias or name (only one partition-join table per query, or set PARTITION_CACHE_PARTITION_JOIN_TABLE)",
    )
    variant_group.add_argument(
        "--max-component-size",
        type=int,
        default=int(os.getenv("PARTITION_CACHE_MAX_COMPONENT_SIZE", "0")) or None,
        help="Maximum number of tables in query variants (connected components) (default: no limit or PARTITION_CACHE_MAX_COMPONENT_SIZE)",
    )
    variant_group.add_argument(
        "--no-warn-partition-key",
        action="store_true",
        default=os.getenv("PARTITION_CACHE_NO_WARN_PARTITION_KEY", "false").lower() in ("true", "1", "yes"),
        help="Disable warnings for tables not using partition key (default: False or PARTITION_CACHE_NO_WARN_PARTITION_KEY)",
    )
    variant_group.add_argument(
        "--bucket-steps",
        type=parse_bucket_steps,
        default=parse_bucket_steps(os.getenv("PARTITION_CACHE_BUCKET_STEPS", "1.0")),
        help="Step size for normalizing distance conditions (e.g., 1.0, 0.5), a JSON dict of per-attribute steps "
        '(e.g. \'{"alt": 500, "vrate": 1}\'), or a JSON list of such levels (default: 1.0 or PARTITION_CACHE_BUCKET_STEPS)',
    )
    variant_group.add_argument(
        "--add-constraints",
        type=str,
        default=os.getenv("PARTITION_CACHE_ADD_CONSTRAINTS", None),
        help='JSON dict mapping table names to constraints to add, e.g. \'{"table": "col = val"}\' (default: None or PARTITION_CACHE_ADD_CONSTRAINTS)',
    )
    variant_group.add_argument(
        "--remove-constraints-all",
        type=str,
        default=os.getenv("PARTITION_CACHE_REMOVE_CONSTRAINTS_ALL", None),
        help='JSON list of attribute names to remove from all query variants, e.g. \'["col1", "col2"]\' (default: None or PARTITION_CACHE_REMOVE_CONSTRAINTS_ALL)',
    )
    variant_group.add_argument(
        "--remove-constraints-add",
        type=str,
        default=os.getenv("PARTITION_CACHE_REMOVE_CONSTRAINTS_ADD", None),
        help='JSON list of attribute names to remove, creating additional variants, e.g. \'["col1", "col2"]\' (default: None or PARTITION_CACHE_REMOVE_CONSTRAINTS_ADD)',
    )
    variant_group.add_argument(
        "--max-conditions-removed",
        type=int,
        default=int(os.getenv("PARTITION_CACHE_MAX_CONDITIONS_REMOVED", "0")) or None,
        help="Maximum number of conditions to remove per table when generating attribute variants. "
        "Default: 1 (remove one condition at a time). Higher values generate more variants via C(n,k) combinations. "
        "(default: 1 or PARTITION_CACHE_MAX_CONDITIONS_REMOVED)",
    )
    variant_group.add_argument(
        "--skip-partition-key-joins",
        type=lambda value: [key.strip() for key in value.split(",") if key.strip()],
        default=[key.strip() for key in os.getenv("PARTITION_CACHE_SKIP_PARTITION_KEY_JOINS", "").split(",") if key.strip()],
        help="Comma-separated partition keys whose variants get no equality on the partition key between tables, as needed for "
        "time buckets used with temporal dilation (geometry keys always skip it). Lookups must use the same setting "
        "(default: none or PARTITION_CACHE_SKIP_PARTITION_KEY_JOINS)",
    )


def resolve_cache_backend(args: argparse.Namespace) -> str:
    """
    Resolve cache backend from arguments or environment.

    Args:
        args: Parsed command line arguments

    Returns:
        Cache backend string

    Raises:
        SystemExit: If no cache backend is specified
    """
    cache_backend = getattr(args, "cache_backend", None) or os.getenv("CACHE_BACKEND")

    if not cache_backend:
        print("Error: No cache backend specified. Use --cache-backend or set CACHE_BACKEND environment variable")
        print("Available backends: postgresql_array, postgresql_bit, postgresql_roaringbit, redis_set, redis_bit, rocksdb_set, rocksdb_bit, rocksdict, postgis_bbox, rocksdict_h3_grouped")
        sys.exit(1)

    return cache_backend


def resolve_database_name(args: argparse.Namespace) -> str:
    """
    Resolve database name from arguments or environment.

    Args:
        args: Parsed command line arguments

    Returns:
        Database name string

    Raises:
        SystemExit: If no database name is specified
    """
    db_name = getattr(args, "db_name", None) or os.getenv("DB_NAME")

    if not db_name:
        print("Error: No database name specified. Use --db-name or set DB_NAME environment variable")
        sys.exit(1)

    return db_name


def validate_mutual_exclusivity(args: argparse.Namespace, groups: list[tuple[str, list[str]]]) -> None:
    """
    Validate mutual exclusivity of argument groups.

    Args:
        args: Parsed command line arguments
        groups: List of (group_name, arg_names) tuples for mutual exclusivity validation

    Raises:
        SystemExit: If mutual exclusivity is violated
    """
    for _group_name, arg_names in groups:
        specified_args = [arg for arg in arg_names if getattr(args, arg.replace("-", "_"), None)]

        if len(specified_args) == 0:
            print(f"Error: One of {', '.join(f'--{arg}' for arg in arg_names)} must be specified")
            sys.exit(1)
        elif len(specified_args) > 1:
            print(f"Error: Only one of {', '.join(f'--{arg}' for arg in specified_args)} can be specified")
            sys.exit(1)


def sql_dialect_for_backend(db_backend: str | None) -> str:
    """The sqlglot dialect for a --db-backend value (postgresql, mysql, sqlite); PostgreSQL by default."""
    return {"postgresql": "postgres", "mysql": "mysql", "sqlite": "sqlite"}.get(db_backend or "", "postgres")


def get_database_connection_params(args: argparse.Namespace, backend_type: str | None = None) -> dict[str, Any]:
    """
    Get database connection parameters based on backend type and environment.

    Args:
        args: Parsed command line arguments
        backend_type: Database backend type (uses args.db_backend if not specified)

    Returns:
        Dictionary of connection parameters
    """
    backend = backend_type or getattr(args, "db_backend", "postgresql")

    if backend == "postgresql":
        return {
            "host": os.getenv("PG_DB_HOST", os.getenv("DB_HOST", "localhost")),
            "port": int(os.getenv("PG_DB_PORT", os.getenv("DB_PORT", "5432"))),
            "user": os.getenv("PG_DB_USER", os.getenv("DB_USER", "postgres")),
            "password": os.getenv("PG_DB_PASSWORD", os.getenv("DB_PASSWORD", "postgres")),
            "dbname": resolve_database_name(args),
        }
    elif backend == "mysql":
        return {
            "host": os.getenv("MY_DB_HOST", os.getenv("DB_HOST", "localhost")),
            "port": int(os.getenv("MY_DB_PORT", os.getenv("DB_PORT", "3306"))),
            "user": os.getenv("MY_DB_USER", os.getenv("DB_USER", "root")),
            "password": os.getenv("MY_DB_PASSWORD", os.getenv("DB_PASSWORD", "root")),
            "dbname": resolve_database_name(args),
        }
    elif backend == "sqlite":
        return {"db_path": getattr(args, "db_dir", "data/test_db.sqlite")}
    else:
        raise ValueError(f"Unsupported database backend: {backend}")


ConnectionTarget = tuple[str, int, str]


def data_connection_target(args: argparse.Namespace) -> ConnectionTarget | None:
    """(host, port, database) of the PostgreSQL data connection get_database_connection_params gives, or None.

    None when --db-backend is not postgresql or no database name is configured (--db-name or DB_NAME).
    """
    if getattr(args, "db_backend", None) != "postgresql" or not (getattr(args, "db_name", None) or os.getenv("DB_NAME")):
        return None
    try:
        params = get_database_connection_params(args, "postgresql")
        return str(params["host"]), int(params["port"]), str(params["dbname"])
    except (TypeError, ValueError):
        return None


def cache_connection_target(cache_handler: Any) -> ConnectionTarget | None:
    """(host, port, database) the cache handler's psycopg connection resolved to, or None if it has none.

    The PostgreSQL handlers keep the connection in ``db``, rocksdict_h3_grouped in ``pg_conn``; the values come from
    ``connection.info``, i.e. what the connection actually uses, not the variables it was configured from.
    """
    for attribute in ("db", "pg_conn"):
        info = getattr(getattr(cache_handler, attribute, None), "info", None)
        host, port, dbname = (getattr(info, name, None) for name in ("host", "port", "dbname"))
        if isinstance(host, str) and host and isinstance(dbname, str) and dbname and isinstance(port, int | str):
            try:
                return host, int(port), dbname
            except ValueError:
                return None
    return None


def _is_loopback(host: str) -> bool:
    if host == "localhost" or host.endswith(".localhost"):
        return True
    try:
        return ipaddress.ip_address(host.split("%")[0]).is_loopback
    except ValueError:
        return False


@functools.lru_cache(maxsize=64)
def _host_addresses(host: str) -> frozenset[str] | None:
    """The addresses ``host`` resolves to, None if it does not resolve; cached, the monitor checks every fragment."""
    try:
        return frozenset(str(info[4][0]).split("%")[0] for info in socket.getaddrinfo(host, None))
    except (OSError, UnicodeError):
        return None


def _same_host(host_a: str, host_b: str) -> bool:
    """Whether two libpq host values name the same server host.

    Loopback spellings (``localhost``, ``127.0.0.1``, ``::1``, ...) are one host; other names are the same host when
    the addresses they resolve to intersect, or, when one does not resolve, when they are equal ignoring case. A
    Unix-socket directory is the same host only as the same directory.
    """
    a, b = host_a.strip().lower(), host_b.strip().lower()
    if a == b:
        return True
    if a.startswith("/") or b.startswith("/"):
        return False
    if _is_loopback(a) and _is_loopback(b):
        return True
    addresses_a, addresses_b = _host_addresses(a), _host_addresses(b)
    if addresses_a is None or addresses_b is None:
        return False
    return bool(addresses_a & addresses_b)


def lazy_insertion_refusal(data_target: ConnectionTarget | None, cache_target: ConnectionTarget | None) -> str | None:
    """Why fragments must not be executed on the cache handler's connection (lazy insertion), or None if they may.

    Lazy insertion executes a fragment on the cache handler's connection, not on the data connection. Both must reach
    the same server and database: the ports and database names must be equal and the hosts the same host (see
    _same_host). A Unix-socket directory never matches a TCP host: when in doubt, the fragment runs on the data
    connection.

    Args:
        data_target: (host, port, database) of the data connection, None if it is not PostgreSQL or not configured.
        cache_target: (host, port, database) of the cache handler's connection, None if it has none.
    """
    if data_target is None:
        return "the data connection is not a configured PostgreSQL database (--db-backend postgresql with --db-name or DB_NAME)"
    if cache_target is None:
        return "the cache handler has no PostgreSQL connection that could be compared with the data connection"
    data_host, data_port, data_db = data_target
    cache_host, cache_port, cache_db = cache_target
    if _same_host(data_host, cache_host) and data_port == cache_port and data_db == cache_db:
        return None
    reason = f"the cache handler connects to {cache_host}:{cache_port}/{cache_db}, the data connection to {data_host}:{data_port}/{data_db}"
    if (data_host.strip().startswith("/")) != (cache_host.strip().startswith("/")):
        reason += " (a Unix socket and a TCP host are not assumed to be the same server)"
    return (
        f"{reason}; to use lazy insertion, give both the same host (DB_HOST / PG_DB_HOST or the handler's own host variable), "
        "port (DB_PORT / PG_DB_PORT) and database (DB_NAME / --db-name)"
    )


def lazy_insertion_refusal_for(args: argparse.Namespace, cache_handler: Any) -> str | None:
    """lazy_insertion_refusal for the data connection of ``args`` and the connection of ``cache_handler``."""
    return lazy_insertion_refusal(data_connection_target(args), cache_connection_target(cache_handler))


def setup_logging(verbose: bool = False) -> None:
    """
    Setup consistent logging configuration for CLI tools.

    Args:
        verbose: Whether to enable verbose logging
    """
    import logging

    level = logging.DEBUG if verbose else logging.INFO
    format_string = "%(asctime)s - %(name)s - %(levelname)s - %(message)s" if verbose else "%(levelname)s: %(message)s"

    logging.basicConfig(level=level, format=format_string, datefmt="%Y-%m-%d %H:%M:%S")


# ---------------------------------------------------------------------------
# Shared database connection and introspection helpers
# ---------------------------------------------------------------------------


def get_db_connection():
    """Get database connection using environment variables."""
    import psycopg

    return psycopg.connect(
        host=os.getenv("DB_HOST"),
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        dbname=os.getenv("DB_NAME"),
    )


def get_pg_cron_connection():
    """Get pg_cron database connection using environment variables."""
    import psycopg

    return psycopg.connect(
        host=os.getenv("PG_CRON_HOST", os.getenv("DB_HOST")),
        port=int(os.getenv("PG_CRON_PORT", os.getenv("DB_PORT", "5432"))),
        user=os.getenv("PG_CRON_USER", os.getenv("DB_USER")),
        password=os.getenv("PG_CRON_PASSWORD", os.getenv("DB_PASSWORD")),
        dbname=os.getenv("PG_CRON_DATABASE", "postgres"),
    )


def get_cache_database_name() -> str:
    """Get the cache database name from environment."""
    return os.getenv("DB_NAME", "postgres")


def get_cron_database_name() -> str:
    """Get the cron database name from environment."""
    return os.getenv("PG_CRON_DATABASE", "postgres")


def table_exists(conn, table_name: str) -> bool:
    """Check if a table exists in the database."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = %s)",
            [table_name],
        )
        result = cur.fetchone()
        return bool(result and result[0])


def function_exists(conn, function_name: str) -> bool:
    """Check if a function exists in the database."""
    with conn.cursor() as cur:
        cur.execute("SELECT EXISTS (SELECT 1 FROM pg_proc WHERE proname = %s)", [function_name])
        result = cur.fetchone()
        return bool(result and result[0])


def ensure_role_exists(conn, role_name: str, create_if_missing: bool = False) -> tuple[bool, str]:
    """Check if a PostgreSQL role exists and optionally create it.

    Args:
        conn: Active psycopg connection (must have sufficient privileges for CREATE ROLE if *create_if_missing* is True).
        role_name: Name of the role to check/create.
        create_if_missing: When True, attempt ``CREATE ROLE <role_name> LOGIN`` if the role does not exist.

    Returns:
        Tuple of (success, message).  *success* is True when the role exists
        (either pre-existing or newly created).
    """
    from psycopg import sql as psycopg_sql

    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", [role_name])
        if cur.fetchone() is not None:
            return True, f"Role '{role_name}' already exists"

    if not create_if_missing:
        return False, f"Role '{role_name}' does not exist (use --create-role to create it)"

    try:
        with conn.cursor() as cur:
            cur.execute(psycopg_sql.SQL("CREATE ROLE {} LOGIN").format(psycopg_sql.Identifier(role_name)))
        conn.commit()
        return True, f"Role '{role_name}' created successfully"
    except Exception as e:
        conn.rollback()
        return False, f"Failed to create role '{role_name}': {e}"
