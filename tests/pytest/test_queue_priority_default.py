"""The default queue priority pushes what 1.1.4 pushed: a recording of the PostgreSQL handler's statements.

``record()`` pushes fragments through the public push function and the PostgreSQL handler, with a mocked connection,
under the settings 1.1.4 had (no setting, ``size_priority``, ``QUERY_QUEUE_SIZE_PRIORITY``), along the batch helper and
the fallback statements. It records every statement with its parameters, the handler calls of the public push and the
return values. It uses only names 1.1.4 has; ``V1_1_4_DIGEST`` is the digest of the same recording taken on 1.1.4.
"""

import hashlib
import os
from unittest.mock import MagicMock, patch

from partitioncache.queue import push_to_query_fragment_queue
from partitioncache.queue_handler.postgresql import PostgreSQLQueueHandler

V1_1_4_LINES = 306
V1_1_4_DIGEST = "43a906bef81a19c5fb77b3c444179a8668ee2409"
ENVIRONMENT = ("QUERY_QUEUE_SIZE_PRIORITY", "QUERY_QUEUE_PRIORITY")


def _fragment(tables: int) -> str:
    aliases = [f"t{i}" for i in range(1, tables + 1)]
    joins = [f"{alias}.region_id = t1.region_id" for alias in aliases[1:]]
    return f"SELECT DISTINCT t1.region_id FROM {', '.join(f'readings AS {alias}' for alias in aliases)} WHERE {' AND '.join(joins + ['t1.x > 0'])}"


PAIRS = [(_fragment(3), "h3"), (_fragment(1), "h1"), (_fragment(12), "h12"), ("SELECT a FROM x UNION SELECT a FROM y", "hu"), (_fragment(2), "h2")]
STATUSES = {
    "all created": ["inserted"] * len(PAIRS),
    "mixed": ["inserted", "updated", "inserted", "skipped_locked", "inserted"],
    "none created": ["updated"] * len(PAIRS),
}


def _handler():
    cursor = MagicMock()
    connection = MagicMock()
    connection.closed = False
    connection.cursor.return_value = cursor
    handler = PostgreSQLQueueHandler.__new__(PostgreSQLQueueHandler)
    handler.fragment_queue_table = "q_fragment"
    handler.original_queue_table = "q_original"
    handler._get_connection = MagicMock(return_value=connection)  # type: ignore[method-assign]
    return handler, connection, cursor


def _statement(statement) -> str:
    return statement if isinstance(statement, str) else statement.as_string(None)


def _executed(cursor) -> list[str]:
    return [f"  {_statement(call.args[0])} | {call.args[1:]!r}" for call in cursor.execute.call_args_list]


def _record_handler(lines: list[str], options: dict) -> None:
    for name, statuses in STATUSES.items():
        handler, connection, cursor = _handler()
        cursor.fetchall.return_value = [(i + 1, h, "pk", status) for i, ((_, h), status) in enumerate(zip(PAIRS, statuses, strict=True))]
        result = handler.push_to_query_fragment_queue(PAIRS, "pk", "integer", "backend" if name == "mixed" else None, **options)
        lines.append(f"handler {options} {name}: {result} commits={connection.commit.call_count}")
        lines.extend(_executed(cursor))
    handler, connection, cursor = _handler()
    cursor.execute.side_effect = [RuntimeError("helper unavailable")] + [None] * len(PAIRS)
    result = handler.push_to_query_fragment_queue(PAIRS, "pk", "integer", **options)
    lines.append(f"handler {options} fallback: {result} rollbacks={connection.rollback.call_count} commits={connection.commit.call_count}")
    lines.extend(_executed(cursor))


def _record_public_push(lines: list[str], options: dict) -> None:
    with patch("partitioncache.queue._get_queue_handler") as get_handler:
        result = push_to_query_fragment_queue(PAIRS[:2], "pk", "integer", None, None, **options)
        lines.append(f"public {options}: {result is get_handler.return_value.push_to_query_fragment_queue.return_value}")
        lines.append(f"  {get_handler.return_value.push_to_query_fragment_queue.call_args!r}")


def record() -> list[str]:
    """Pushes under every 1.1.4 setting; the environment is restored afterwards."""
    saved = {name: os.environ.pop(name, None) for name in ENVIRONMENT}
    lines: list[str] = []
    try:
        for environment in (None, "true", "false", "0", "YES", ""):
            if environment is not None:
                os.environ["QUERY_QUEUE_SIZE_PRIORITY"] = environment
            for options in ({}, {"size_priority": True}, {"size_priority": False}):
                lines.append(f"== QUERY_QUEUE_SIZE_PRIORITY={environment!r}")
                _record_handler(lines, options)
                _record_public_push(lines, options)
            os.environ.pop("QUERY_QUEUE_SIZE_PRIORITY", None)
    finally:
        for name, value in saved.items():
            os.environ.pop(name, None)
            if value is not None:
                os.environ[name] = value
    return lines


def digest(lines: list[str]) -> str:
    return hashlib.sha1("\n".join(lines).encode()).hexdigest()


def test_default_pushes_what_1_1_4_pushed():
    lines = record()
    assert (len(lines), digest(lines)) == (V1_1_4_LINES, V1_1_4_DIGEST)


if __name__ == "__main__":
    recorded = record()
    print(len(recorded), digest(recorded))
