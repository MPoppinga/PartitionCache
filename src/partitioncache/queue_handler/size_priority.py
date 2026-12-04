"""Fragment queue priority by fragment size: which fragments of all queued queries are popped first.

The fragment queue pops the highest priority first. A new fragment gets its priority from the rule:

- ``smallest_first`` (the default): ``SIZE_PRIORITY_BASE - relations``, so the smaller fragments of all queued queries
  pop first and their cached keys can restrict the larger ones.
- ``largest_first``: ``relations``, so the most specific fragments of all queued queries pop first.
- ``none``: 1 for every fragment, so fragments pop in push order.

``relations`` is the number of tables in the fragment's outer FROM, counted on the text that is queued (the
``SELECT DISTINCT`` variant, never a rewritten execution text); a statement that is not a single SELECT gets 1
under every rule. A push of a fragment that is already waiting adds 1 under every rule. A query that is pushed again
pushes all its fragments again, so they all gain 1 and keep their order; the fragments of a query pushed more often
can pop before the fragments of other queries that the rule would put first. The priority column is a signed
INTEGER, so with ``smallest_first`` fragments with more than SIZE_PRIORITY_BASE relations get priorities below 0 and
still pop after the smaller ones.

The rule comes from the argument ``queue_priority``, or from ``size_priority`` (True: ``smallest_first``, False:
``none``); then from the environment variable QUERY_QUEUE_PRIORITY, then from QUERY_QUEUE_SIZE_PRIORITY (false:
``none``); else it is ``smallest_first``.
"""

import os
from typing import Literal, cast, get_args

from partitioncache.query_processor import variant_size

QueuePriority = Literal["smallest_first", "largest_first", "none"]
QUEUE_PRIORITIES: tuple[str, ...] = get_args(QueuePriority)
QUEUE_PRIORITY_ENV = "QUERY_QUEUE_PRIORITY"
SIZE_PRIORITY_ENV = "QUERY_QUEUE_SIZE_PRIORITY"
SIZE_PRIORITY_BASE = 10


def resolve_queue_priority(queue_priority: str | None = None, size_priority: bool | None = None) -> QueuePriority:
    """The rule new fragments are prioritized by (see the module docstring for the order of the settings).

    A setting overrides the ones after it without a check; only the two settings of one level (the arguments, or the
    two environment variables) are compared.

    Raises:
        ValueError: For an unknown rule, and when ``queue_priority`` and ``size_priority``, or QUERY_QUEUE_PRIORITY and
            QUERY_QUEUE_SIZE_PRIORITY, are both given and name different rules.
    """
    rule = _rule(queue_priority, size_priority, "queue_priority", "size_priority")
    if rule is not None:
        return rule
    environment_rule = os.getenv(QUEUE_PRIORITY_ENV, "").strip().lower() or None
    environment_size = os.getenv(SIZE_PRIORITY_ENV)
    size_setting = None if environment_size is None else environment_size.strip().lower() in ("true", "1", "yes")
    rule = _rule(environment_rule, size_setting, QUEUE_PRIORITY_ENV, SIZE_PRIORITY_ENV)
    return "smallest_first" if rule is None else rule


def _rule(queue_priority: str | None, size_priority: bool | None, rule_name: str, alias_name: str) -> QueuePriority | None:
    """The rule a setting and its size-priority alias give, or None if neither is set."""
    alias: QueuePriority | None = None if size_priority is None else ("smallest_first" if size_priority else "none")
    if queue_priority is None:
        return alias
    if queue_priority not in QUEUE_PRIORITIES:
        raise ValueError(f"Unknown queue priority {queue_priority!r} ({rule_name}), expected one of {QUEUE_PRIORITIES}")
    if alias is not None and alias != queue_priority:
        raise ValueError(f"{rule_name}={queue_priority!r} contradicts {alias_name}={size_priority} ({alias})")
    return cast(QueuePriority, queue_priority)


def queue_priority_log(rule: QueuePriority) -> str:
    """The rule as the monitor logs it: ENABLED or DISABLED as before the rule existed, and the rule if it is new."""
    return {"smallest_first": "ENABLED", "none": "DISABLED"}.get(rule, f"ENABLED ({rule})")


def size_priority_enabled(size_priority: bool | None = None) -> bool:
    """Whether new fragments get a size priority (any rule but ``none``); kept for callers of the size_priority switch."""
    return resolve_queue_priority(size_priority=size_priority) != "none"


def fragment_priority(query: str, rule: str) -> int:
    """The priority a new fragment gets under a rule; 1 for a statement that is not a single SELECT, and under ``none``."""
    if rule == "smallest_first":
        return fragment_size_priority(query)
    if rule not in QUEUE_PRIORITIES:
        raise ValueError(f"Unknown queue priority {rule!r}, expected one of {QUEUE_PRIORITIES}")
    size = variant_size(query)
    if rule == "none" or size is None:
        return 1
    return size[0]


def fragment_size_priority(query: str) -> int:
    """The priority a new fragment gets with ``smallest_first``; 1 for a statement that is not a single SELECT."""
    size = variant_size(query)
    if size is None:
        return 1
    return SIZE_PRIORITY_BASE - size[0]
