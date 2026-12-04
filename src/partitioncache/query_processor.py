"""
Methods for splitting and reassembling queries
"""

import hashlib
import itertools
import logging
import re
import warnings
from collections import defaultdict
from collections.abc import Callable
from decimal import Decimal, InvalidOperation
from itertools import combinations
from typing import Any

import networkx as nx  # type: ignore
import sqlglot
import sqlglot.expressions as exp
import sqlglot.optimizer
import sqlglot.optimizer.canonicalize
import sqlglot.optimizer.normalize
import sqlglot.optimizer.simplify
from sqlglot.errors import ParseError

import partitioncache.sqlglot_compat  # noqa: F401 -- keeps ST_Point/ST_MakePoint as parsed before sqlglot 26

logger = logging.getLogger("PartitionCache")

# Mapping of deprecated parameter names to their new names
_DEPRECATED_PARAM_ALIASES: dict[str, str] = {
    "star_join_table": "partition_join_table",
    "auto_detect_star_join": "auto_detect_partition_join",
}


def handle_deprecated_kwargs(kwargs: dict[str, Any], func_name: str) -> dict[str, Any]:
    """Handle backward-compatible deprecated parameter names.

    Translates old star_join_* parameter names to partition_join_* equivalents,
    emitting a DeprecationWarning for each one used.
    """
    result: dict[str, Any] = {}
    for old_name, new_name in _DEPRECATED_PARAM_ALIASES.items():
        if old_name in kwargs:
            warnings.warn(
                f"Parameter '{old_name}' is deprecated in {func_name}(), "
                f"use '{new_name}' instead.",
                DeprecationWarning,
                stacklevel=3,
            )
            result[new_name] = kwargs.pop(old_name)
    if kwargs:
        raise TypeError(f"{func_name}() got unexpected keyword arguments: {list(kwargs.keys())}")
    return result


# Fragments are executed on PostgreSQL, so queries are parsed and rendered in its dialect. The default dialect
# renders an array constructor ARRAY[...] as ARRAY(...), which PostgreSQL rejects.
_DIALECT = "postgres"

# An alias as the condition split recognises it: word characters, not starting with a digit
_IDENTIFIER_RE = re.compile(r"[^\W\d]\w*")
_ALIAS_REFERENCE_RE = re.compile(_IDENTIFIER_RE.pattern + r"(?=\.)")


def _as_regexp_like(node: exp.Expr) -> exp.Expr:
    if isinstance(node, exp.RegexpILike):
        return exp.RegexpLike(this=node.this, expression=node.expression, flag=exp.Literal.string("i"))
    return node


def _require_literal_patterns(parsed: exp.Expr, kinds: tuple[type[exp.Expr], ...]) -> None:
    """Raise ParseError unless every regex match of ``kinds`` compares against a plain string literal."""
    for match in parsed.find_all(*kinds):
        pattern = match.expression
        if not (isinstance(pattern, exp.Literal) and pattern.is_string):
            raise ParseError(
                f"Unsupported '{match.sql(dialect=_DIALECT)}': PartitionCache reads '~' only as a regex match against a plain string "
                "literal (a.col ~ 'pattern'), not as a PostGIS bounding-box operator (a.geom ~ b.geom, a.geom ~ 'POINT(1 1)'::geometry)"
            )


def normalize_regex_operators(query: str) -> str:
    """Rewrite the case-insensitive regex match ``a ~* 'p'`` into ``REGEXP_LIKE(a, 'p', 'i')``.

    Rendered for PostgreSQL it is ``~*`` again (``sqlglot_compat`` keeps the flag). ``a ~ 'p'`` and ``a !~ 'p'`` are
    kept as they are. Any query without ``~*`` is returned unchanged, so its hashes stay the same.

    Raises:
        sqlglot.errors.ParseError: if the query does not parse, or if a regex match does not compare against a plain
            string literal. PostGIS uses ``~`` and ``~=`` for bounding-box containment and equality
            (``a.geom ~ b.geom``, ``a.geom ~ 'POINT(1 1)'::geometry``), which must not become a regex match.
            ``apply_cache`` runs such queries without the cache, as before.
    """
    if "~" not in query:
        return query
    parsed = sqlglot.parse_one(query, read=_DIALECT)
    _require_literal_patterns(parsed, (exp.RegexpLike, exp.RegexpILike))
    if parsed.find(exp.RegexpILike) is None:
        return query
    return parsed.transform(_as_regexp_like).sql(dialect=_DIALECT)


def _has_alias_that_needs_quotes(query: str) -> bool:
    """True if a table of the outermost FROM clause has an alias (or, without one, a name) the condition split does not recognise."""
    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)
    except Exception:
        return False
    select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if select is None:
        return False
    return any(
        not _IDENTIFIER_RE.fullmatch(table.alias_or_name) for table in select.find_all(exp.Table) if table.parent_select is select
    )


def _has_with_clause(query: str) -> bool:
    """True if the query has a WITH clause anywhere; False also when it cannot be parsed."""
    try:
        return sqlglot.parse_one(query, read=_DIALECT).find(exp.With) is not None
    except Exception:
        return False


_VARIANT_ALIAS_RE = re.compile(r"t\d+")
_PARTITION_JOIN_ALIAS_RE = re.compile(r"p1")


def _subquery_alias_conflict(query: str, variant_alias_re: re.Pattern[str] = _VARIANT_ALIAS_RE) -> str | None:
    """Return a name a subquery defines that the alias renaming would capture, or None.

    Variants rename the outer aliases to t1, t2, ... (and a partition-join table to p1) by text, also inside
    subqueries. That is wrong when a subquery defines a table or alias named like an outer alias (its own
    references would be renamed too), or defines a name matching ``variant_alias_re`` while referencing an outer
    alias (the renamed reference would bind to the subquery's table).
    """
    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)
    except Exception:
        return None
    outermost = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if outermost is None:
        return None
    outer_aliases = {table.alias_or_name for table in outermost.find_all(exp.Table) if table.parent_select is outermost}
    # Only the outermost SELECT's conditions reach the variants (not the other branches of a set operation)
    for source in outermost.find_all(exp.Table, exp.Subquery):
        if source.parent_select is outermost:
            continue
        names = {source.alias} | ({source.name} if isinstance(source, exp.Table) else set())
        names.discard("")
        if names & outer_aliases:
            return sorted(names & outer_aliases)[0]
        scope = source.parent_select
        variant_names = sorted(name for name in names if variant_alias_re.fullmatch(name))
        if variant_names and scope is not None and any(column.table in outer_aliases for column in scope.find_all(exp.Column)):
            return variant_names[0]
    return None


def query_contains_top_level_outer_join(query: str) -> bool:
    """Return True if the query has a LEFT/RIGHT/FULL JOIN at the outermost SELECT scope.

    Outer joins cannot be safely decomposed into partition-cache variants. The
    comma-join rewrite used during normalization (see ``normalize_joins_to_cross_join``)
    has inner-join semantics: it drops rows of the preserved side that have no join
    partner. The partition-key set produced by such a rewritten variant would therefore
    be a *subset* of the original query's set, violating the relaxation invariant that
    every variant must match at least all partition keys of the original query. Applying
    such a cache entry could exclude valid partitions (false negatives). Callers must
    exclude these queries from variant generation and execute them unchanged.

    Only the outermost SELECT scope is inspected. Outer joins nested inside subqueries,
    ``EXISTS`` or ``IN`` clauses are preserved verbatim by normalization and are safe.

    Args:
        query: SQL query string to inspect.

    Returns:
        True if a top-level LEFT/RIGHT/FULL join is present, False otherwise (including
        when the query cannot be parsed).
    """
    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)
    except Exception:
        return False

    select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if not select:
        return False

    for join in select.find_all(exp.Join):
        if join.find_ancestor(exp.Subquery) or join.find_ancestor(exp.Exists) or join.find_ancestor(exp.In):
            continue
        if join.args.get("side"):
            return True
    return False


def normalize_joins_to_cross_join(query: str) -> str:
    """
    Convert explicit inner JOIN ON syntax to comma-separated FROM with conditions in WHERE.

    This normalization ensures that queries using inner ``JOIN ON`` syntax produce the
    same query variants as equivalent queries using comma joins with WHERE conditions.

    Example:
        SELECT t.id FROM trips t JOIN pois p ON ST_DWithin(t.geom, p.geom, 500) WHERE t.fare > 10
        →
        SELECT t.id FROM trips AS t, pois AS p WHERE ST_DWithin(t.geom, p.geom, 500) AND t.fare > 10

    Args:
        query: SQL query string to normalize

    Note:
        Outer JOINs (LEFT, RIGHT, FULL) are **not** converted, because the comma-join
        rewrite has inner-join semantics and would drop preserved-side rows without a
        join partner (see ``query_contains_top_level_outer_join``). When a top-level
        outer join is present the query is returned unchanged; such queries are excluded
        from variant generation upstream and executed as-is.

    Returns:
        Normalized query with inner JOINs converted to comma joins, or the query
        unchanged if it contains a top-level outer join.
    """
    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)
    except Exception:
        return query

    select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if not select:
        return query

    # Outer joins are not safe to flatten into comma joins; leave the query untouched.
    if query_contains_top_level_outer_join(query):
        return query

    # Only collect JOINs at the current SELECT scope — skip JOINs inside subqueries/CTEs/EXISTS
    joins = [
        j
        for j in select.find_all(exp.Join)
        if not j.find_ancestor(exp.Subquery) and not j.find_ancestor(exp.Exists) and not j.find_ancestor(exp.In)
    ]
    if not joins:
        return query  # No JOINs to convert

    # Only process joins that have ON conditions (explicit joins)
    join_conditions = []
    for join in joins:
        on_clause = join.args.get("on")
        if on_clause:
            # The on arg is the condition expression directly
            join_conditions.append(on_clause)
            # Convert to comma join by clearing ON, kind, and side
            join.set("on", None)
            join.set("kind", None)
            join.set("side", None)
        elif join.args.get("kind") or join.args.get("side"):
            # JOIN without ON but with kind (e.g., CROSS JOIN) — just strip kind
            join.set("kind", None)
            join.set("side", None)

    # Add collected ON conditions to WHERE clause
    if join_conditions:
        existing_where = select.args.get("where")
        if existing_where:
            combined = existing_where.this
            for cond in join_conditions:
                combined = exp.And(this=combined, expression=cond)
            select.set("where", exp.Where(this=combined))
        else:
            if len(join_conditions) == 1:
                select.set("where", exp.Where(this=join_conditions[0]))
            else:
                combined = join_conditions[0]
                for cond in join_conditions[1:]:
                    combined = exp.And(this=combined, expression=cond)
                select.set("where", exp.Where(this=combined))

    return parsed.sql(dialect=_DIALECT)


_WIDENING, _SET, _OTHER = "widening", "set", "other"


def _aggregates(select: exp.Select) -> bool:
    """True if the SELECT list computes values over several rows (aggregate or window functions)."""
    return any(expression.find(exp.AggFunc, exp.Window) is not None for expression in select.expressions)


def _distinct_on(select: exp.Select) -> bool:
    distinct = select.args.get("distinct")
    return distinct is not None and distinct.args.get("on") is not None


def _plain_group(select: exp.Select) -> bool:
    """True for a GROUP BY of plain expressions; ROLLUP, CUBE and GROUPING SETS add rows of their own."""
    group = select.args.get("group")
    if group is None or not group.expressions or any(group.args.get(arg) for arg in ("grouping_sets", "cube", "rollup", "totals")):
        return False
    return not any(isinstance(node, exp.Rollup | exp.Cube | exp.GroupingSets | exp.Tuple) for node in group.expressions)


def _subquery_contexts(parsed: exp.Expr, outermost: exp.Select | None) -> dict[int, str]:
    """Classify every nested SELECT by how its rows reach the result of the outermost query.

    ``_WIDENING``: more rows of it can only add rows to the outer result (a positive ``IN``, ``= ANY`` or ``EXISTS``
    in a WHERE of conjunctions and disjunctions, a branch of a UNION or INTERSECT, the left branch of an EXCEPT,
    a table of an inner join, each inside a widening SELECT). ``_SET``: only which rows it has matters, not their
    number or order (the same predicates negated, ``<op> ALL``, or in any other expression). ``_OTHER``: anything
    else, e.g. a scalar subquery or the table of an outer join.

    Returns:
        ``id(select)`` -> context for every SELECT except ``outermost``.
    """
    contexts: dict[int, str] = {}

    def context(select: exp.Select) -> str:
        if id(select) not in contexts:
            contexts[id(select)] = classify(select)
        return contexts[id(select)]

    def classify(select: exp.Select) -> str:
        node: exp.Expr = select
        monotone = True
        parent = node.parent
        while isinstance(parent, exp.Subquery | exp.Paren | exp.SetOperation):
            if isinstance(parent, exp.Intersect | exp.Except) and not parent.args.get("distinct"):
                return _OTHER  # INTERSECT ALL / EXCEPT ALL count rows
            if isinstance(parent, exp.Except) and node is not parent.this:
                monotone = False
            node, parent = parent, parent.parent
        if parent is None:  # a branch of a set operation at the top: its rows are result rows
            return _WIDENING if monotone else _SET
        if isinstance(parent, exp.From | exp.Join):
            if node is not parent.this or (isinstance(parent, exp.Join) and (parent.side or parent.kind not in ("", "INNER", "CROSS"))):
                return _OTHER
            host = parent.parent
            if host is outermost:  # its SELECT list becomes * and its row limits go
                return _WIDENING if monotone else _SET
            if not isinstance(host, exp.Select) or _aggregates(host) or _distinct_on(host):
                return _OTHER
            host_context = context(host)
            if host_context == _WIDENING:
                return _WIDENING if monotone else _SET
            if host_context == _SET and not any(host.args.get(clause) for clause in ("limit", "offset", "having")):
                return _SET  # the host keeps no clause that counts or orders this table's rows
            return _OTHER
        if (isinstance(parent, exp.In) and node is parent.args.get("query")) or isinstance(parent, exp.Exists):
            predicate: exp.Expr = parent
        elif isinstance(parent, exp.Any | exp.All) and isinstance(parent.parent, exp.Binary) and parent.parent.expression is parent:
            predicate = parent.parent
            monotone = monotone and isinstance(parent, exp.Any)
        else:
            return _OTHER
        # The predicate depends only on which rows exist; it widens with them only in a WHERE of ANDs and ORs
        while isinstance(predicate.parent, exp.And | exp.Or | exp.Paren):
            predicate = predicate.parent
        where = predicate.parent
        if not monotone or not isinstance(where, exp.Where) or not isinstance(where.parent, exp.Select):
            return _SET
        host = where.parent
        return _WIDENING if host is outermost or context(host) == _WIDENING else _SET

    for select in parsed.find_all(exp.Select):
        if select is not outermost:
            context(select)
    return contexts


def _clean_subquery_clauses(select: exp.Select, context: str) -> None:
    """Remove the clauses of a nested SELECT whose removal cannot remove rows from the outer result."""
    distinct_on = _distinct_on(select)
    if context == _WIDENING:
        for clause in ("limit", "offset", "having"):
            select.set(clause, None)
        if not distinct_on:
            select.set("order", None)
        if _plain_group(select) and not _aggregates(select) and select.args.get("order") is None:
            select.set("group", None)
        return
    if select.args.get("limit") or select.args.get("offset") or distinct_on:
        return
    select.set("order", None)  # without row limits and DISTINCT ON the order of the rows never matters
    if context == _SET and _plain_group(select) and not _aggregates(select) and select.args.get("having") is None:
        select.set("group", None)


def _ordered_between(node: exp.Expr) -> exp.Expr:
    """Rewrite ``a BETWEEN SYMMETRIC x AND y`` without SYMMETRIC, which sqlglot's simplification drops.

    With numeric literal bounds the bounds are put in ascending order; otherwise the condition becomes
    ``(a BETWEEN x AND y OR a BETWEEN y AND x)``, its definition.
    """
    if not (isinstance(node, exp.Between) and node.args.get("symmetric")):
        return node
    low, high = node.args["low"], node.args["high"]
    low_value, high_value = _numeric_literal(low, allow_negative=True), _numeric_literal(high, allow_negative=True)
    if low_value is not None and high_value is not None:
        if low_value > high_value:
            low, high = high, low
        return exp.Between(this=node.this, low=low, high=high)
    return exp.paren(
        exp.or_(
            exp.Between(this=node.this.copy(), low=low.copy(), high=high.copy()),
            exp.Between(this=node.this.copy(), low=high.copy(), high=low.copy()),
        )
    )


_FOLDED_IDENTIFIER_RE = re.compile(r"[a-z_][a-z0-9_$]*")


def _needs_its_quotes(identifier: exp.Identifier) -> bool:
    """True for the name (not the alias) of a column, or of a table with an alias, that differs from its folded form.

    A table without an alias is referenced by its name, which the alias handling takes for an alias; it loses
    its quotes as before.
    """
    if _FOLDED_IDENTIFIER_RE.fullmatch(identifier.name):
        return False
    parent = identifier.parent
    if isinstance(parent, exp.Column):
        return parent.args.get("this") is identifier
    if isinstance(parent, exp.Table):
        return bool(parent.alias) and any(parent.args.get(part) is identifier for part in ("this", "db", "catalog"))
    return False


def _unaliased_quoted_table(query: str) -> str | None:
    """Return a quoted table name that needs its quotes but has no alias, or None (also when unparseable).

    Such a table is referenced by its name, which the alias handling treats as an alias and leaves unquoted.
    """
    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)
    except Exception:
        return None
    for table in parsed.find_all(exp.Table):
        if not table.alias and any(
            isinstance(part, exp.Identifier) and part.quoted and not _FOLDED_IDENTIFIER_RE.fullmatch(part.name)
            for part in (table.args.get("this"), table.args.get("db"), table.args.get("catalog"))
        ):
            return table.sql(dialect=_DIALECT)
    return None


def clean_query(query: str) -> str:
    """
    Perform query cleaning to ensure stable output for cache variant generation.

    This function normalizes queries and removes clauses that don't affect which partition keys
    are accessed, ensuring that semantically equivalent queries for caching purposes generate
    the same hash variants.

    Normalizes:
    - JOIN ON syntax → comma-separated FROM with conditions in WHERE

    Removes:
    - SELECT expressions (replaced with *, don't affect partition key access patterns)
    - ORDER BY, LIMIT, OFFSET, GROUP BY and HAVING of the outermost SELECT (removing them can only add rows)
    - The same clauses of a subquery where that cannot remove rows of the outer result: all of them under a
      positive IN, = ANY or EXISTS (GROUP BY only without aggregates in the SELECT list); under NOT IN,
      NOT EXISTS, <op> ALL or in a scalar subquery the subquery stays as written, except an ORDER BY without
      LIMIT, OFFSET or DISTINCT ON
    - Comments
    - Trailing semicolons
    - Unnecessary parentheses in WHERE clauses

    Args:
        query (str): SQL query to clean

    Returns:
        str: Cleaned and normalized query suitable for cache variant generation
    """

    # Comments and whitespace are left to the sqlglot tokenizer: text-level replacements
    # would also rewrite string literals ('a  b' vs 'a b', 'x = y' vs 'x=y') and give
    # non-equivalent queries the same hash.

    # Remove trailing semicolons (they're not part of the SQL statement)
    query = query.rstrip().rstrip(";")

    # Normalize JOINs to comma syntax before parsing for optimization
    query = normalize_joins_to_cross_join(query)

    # Parse the query
    parsed = sqlglot.parse_one(query, read=_DIALECT)

    parsed = parsed.transform(_ordered_between)

    # Normalize the query (building CNF)
    parsed = sqlglot.optimizer.normalize.normalize(parsed)

    # Simplification e.g. Sort comparison operators to ensure consistent order
    parsed = sqlglot.optimizer.simplify.simplify(parsed)

    # The outermost SELECT's ORDER BY, row limits, GROUP BY and HAVING can only remove result rows. In a subquery
    # they go only where that cannot remove rows of the outer result (see _subquery_contexts).
    outermost_select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    contexts = _subquery_contexts(parsed, outermost_select)
    for select_stmt in list(parsed.find_all(exp.Select)):
        if select_stmt is outermost_select:
            for clause in ("order", "limit", "offset", "group", "having"):
                select_stmt.set(clause, None)
        else:
            _clean_subquery_clauses(select_stmt, contexts[id(select_stmt)])

    # Replace only the outermost SELECT expressions with * to avoid confusing
    # downstream regex-based parsing (e.g., aliases containing SQL keywords like FROM)
    # Only the outermost SELECT is replaced; subqueries/CTEs keep their columns
    if outermost_select:
        outermost_select.set("expressions", [exp.Star()])

    # Drop the quotes of identifiers on the AST, where string literals are left untouched: the alias handling
    # downstream does not support quoted aliases, and "name" is name. A table or column name that is not lower
    # case keeps its quotes, since PostgreSQL folds the unquoted name to another table or column.
    for identifier in parsed.find_all(exp.Identifier):
        if not (identifier.quoted and _needs_its_quotes(identifier)):
            identifier.set("quoted", False)

    query = parsed.sql(dialect=_DIALECT, comments=False)

    # Removing tailing semicolon
    query = re.sub(r";\s*$", "", query)

    return query


def all_connected_subgraphs(G: nx.Graph, min_comp_size: int, max_comp_size: int):
    """
    Get all connected subgraphs of the given graph.
    """
    con_comp = sorted(nx.connected_components(G), key=len, reverse=True)

    def recursive_local_expand(node_set, possible, excluded, results, max_size):
        """
        Recursive function to add an extra node to the subgraph being formed
        """
        results.append(node_set)
        if len(node_set) == max_size:
            return
        for j in possible - excluded:
            new_node_set = node_set | {j}
            excluded = excluded | {j}
            new_possible = (possible | set(G.neighbors(j))) - excluded
            recursive_local_expand(new_node_set, new_possible, excluded, results, max_size)

    results: list = []
    for cc in con_comp:
        max_size = len(cc)

        excluded = set()
        for i in G:
            excluded.add(i)
            recursive_local_expand({i}, set(G.neighbors(i)) - excluded, excluded, results, max_size)

    result_set: set = {frozenset(r) for r in results}

    ret: dict[int, Any] = {}

    for r in result_set:
        r_len = len(r)
        # print(r, r_len, min_comp_size, max_comp_size)

        if min_comp_size <= r_len <= max_comp_size:
            if r_len in ret:
                ret[len(r)].append(r)
            else:
                ret[len(r)] = [r]

    return ret


def generate_tuples(
    edges: list[tuple[str, str]],
    table_aliases: list,
    min_component_size: int,
    follow_graph: bool,
    max_component_size: int = 15,
) -> dict[int, list[tuple[str, str]]]:
    """
    Generates sets of tuples of table aliases. Grouped by the number of tables in the tuple.
    If follow_graph is True, the function will only return partial queries that are connected to each other.
    If follow_graph is False, it will return all possible combinations of tables.
    """
    result: dict = {}
    if follow_graph:
        # Get all variants with are connected to each other
        g = nx.Graph(edges)
        # Add all table aliases as nodes, even if there are no edges
        g.add_nodes_from(table_aliases)
        result = all_connected_subgraphs(g, min_component_size, max_component_size)
    else:
        # Get all Permutations
        for i in range(min_component_size, min(max_component_size + 1, len(table_aliases) + 1)):
            result[i] = list(combinations(table_aliases, i))

    return result


def remove_k_conditions(
    conditions: dict[str, list[str]],
    max_removed: int = 1,
    protected_patterns: list[str] | None = None,
) -> list[dict[str, list[str]]]:
    """Generate variants by removing up to max_removed conditions per table.

    For each table key with n > 1 conditions, generates C(n, k) variants
    for k = 1..min(max_removed, n-1), each with k conditions removed.
    Always includes the original (all conditions) as the first element.

    Args:
        conditions: Dict mapping table alias to list of conditions.
        max_removed: Maximum number of conditions to remove per table.
        protected_patterns: If set, conditions containing any of these
            substrings (case-insensitive) are protected from removal.
            Only unprotected conditions are candidates for removal.

    Returns:
        List of condition dicts, starting with the original.
    """
    from itertools import combinations

    def _is_protected(condition: str) -> bool:
        if protected_patterns is None:
            return False
        cond_lower = condition.lower()
        return any(pat.lower() in cond_lower for pat in protected_patterns)

    ret = [conditions]
    for key in conditions:
        conds = conditions[key]
        # Split into protected and removable conditions
        protected = [c for c in conds if _is_protected(c)]
        removable = [c for c in conds if not _is_protected(c)]
        n_removable = len(removable)
        if n_removable < 1:
            continue
        # Must keep at least 1 condition total (protected count toward this)
        min_keep = max(0, 1 - len(protected))
        max_k = min(max_removed, n_removable - min_keep)
        for k in range(1, max_k + 1):
            for kept_removable in combinations(removable, n_removable - k):
                new_conditions = {k2: list(v) for k2, v in conditions.items()}
                new_conditions[key] = protected + list(kept_removable)
                ret.append(new_conditions)
    return ret


def extract_conjunctive_conditions(sql: str) -> list[str]:
    """
    Returns all conjunctive conditions from a query.
    """
    parsed = sqlglot.parse_one(sql, read=_DIALECT)
    where_clause = parsed.find(exp.Where)
    conditions = []

    def extract_conditions_from_expression(expression):
        if isinstance(expression, exp.And):
            extract_conditions_from_expression(expression.left)
            extract_conditions_from_expression(expression.right)
        else:
            conditions.append(expression.sql(dialect=_DIALECT))

    if where_clause:
        extract_conditions_from_expression(where_clause.this)

    return conditions


def _unwrap_condition(condition: str) -> tuple[exp.Expr | None, bool]:
    """Parse a condition and strip parentheses and NOT; returns (node, negated) or (None, False) on parse errors."""
    try:
        node = sqlglot.parse_one(condition, read=_DIALECT)
    except Exception:
        return None, False
    negated = False
    while isinstance(node, exp.Paren | exp.Not):
        negated ^= isinstance(node, exp.Not)
        node = node.this
    return node, negated


def _partition_key_condition_alias(condition: str, partition_key: str, table_aliases: list[str]) -> str | None:
    """Return the outer alias whose partition key the condition restricts, or None if it is no partition key condition.

    A partition key condition depends on one alias's partition key alone: every column outside a subquery is
    ``<alias>.<partition_key>`` of the same alias, and subqueries reference the outer query only through it
    (e.g. ``a.pk IN (...)``, ``a.pk BETWEEN 1 AND 9``, ``(a.pk = 1 OR a.pk = 2)``, ``a.pk % 10 = 3``). It holds
    for every variant. Anything else, e.g. ``NOT EXISTS (... a.pk = x.pk AND DIST(x.x, a.x) < 3)`` or
    ``lo.lo_custkey = c.c_custkey + 1``, is classified by the aliases it references.
    """
    node, _ = _unwrap_condition(condition)
    if node is None:
        return None
    columns = list(node.find_all(exp.Column))
    top_level = [column for column in columns if column.find_ancestor(exp.Select) is None]
    if not top_level or any(column.name != partition_key for column in top_level):
        return None
    # An unqualified partition key column refers to the first table, as before
    aliases = {column.table or (table_aliases[0] if table_aliases else "unknown") for column in top_level}
    if len(aliases) != 1:
        return None
    alias = aliases.pop()
    outer = set(table_aliases) | {alias}
    for column in columns:
        if column.find_ancestor(exp.Select) is not None and column.table in outer and (column.table != alias or column.name != partition_key):
            return None  # a subquery correlated on anything but this alias's partition key
    return alias


def _key_set_queries(query: exp.Expr) -> list[exp.Expr]:
    """Queries whose rows include every row of ``query``: the query itself, or each branch of an INTERSECT."""
    while isinstance(query, exp.Subquery | exp.Paren):
        query = query.this
    if isinstance(query, exp.Intersect):
        return _key_set_queries(query.this) + _key_set_queries(query.expression)
    return [query] if isinstance(query, exp.Select | exp.Union | exp.Except) else []


def _partition_key_subqueries(condition: str, table_aliases: list[str]) -> list[str]:
    """Subqueries whose rows include every partition key a condition admits, for use as variants of their own.

    Only ``<alias>.<pk> IN (subquery)`` and ``<alias>.<pk> = ANY (subquery)`` qualify (each branch of an INTERSECT on
    its own). A negated condition selects the keys to exclude, and a subquery that references an outer alias is no
    query of its own.
    """
    node, negated = _unwrap_condition(condition)
    if negated:
        return []
    if isinstance(node, exp.In) and node.args.get("query") is not None:
        query = node.args["query"]
    elif isinstance(node, exp.EQ) and isinstance(node.expression, exp.Any) and isinstance(node.this, exp.Column):
        query = node.expression.this
    else:
        return []
    return [
        branch.sql(dialect=_DIALECT)
        for branch in _key_set_queries(query)
        if not any(column.table in table_aliases for column in branch.find_all(exp.Column))
    ]


def _is_partition_key_fk_join(condition: str, partition_key: str, table_aliases: list[str]) -> bool:
    """Check whether a condition is an attachment join on the partition key.

    An attachment join is a plain column-to-column equality between two different
    outer table aliases where exactly one side is the partition key column, e.g.
    ``lo.lo_custkey = c.c_custkey``. Such joins connect a dimension table to a
    partition-key-bearing fact table and must be treated as join-graph edges,
    not as partition key conditions.

    Args:
        condition: A single conjunctive condition (SQL text).
        partition_key: The partition key column name.
        table_aliases: Aliases of the outer FROM clause.

    Returns:
        True if the condition is an attachment join, False otherwise (including
        on parse errors, non-equality conditions, or unknown aliases).
    """
    try:
        parsed = sqlglot.parse_one(condition, read=_DIALECT)
        if isinstance(parsed, exp.Paren):
            parsed = parsed.this
        if not isinstance(parsed, exp.EQ):
            return False
        left, right = parsed.left, parsed.right
        if not (isinstance(left, exp.Column) and isinstance(right, exp.Column)):
            return False
        if not (left.table and right.table):
            return False
        if left.table not in table_aliases or right.table not in table_aliases:
            return False
        if left.table == right.table:
            return False
        return (left.name == partition_key) != (right.name == partition_key)
    except Exception:
        return False


def _is_inequality_condition(condition: str) -> bool:
    """Check whether a condition is a plain inequality such as ``p1.id <> p2.id``.

    Such conditions only keep two aliases from binding the same row and restrict
    almost nothing. They stay in every fragment that contains both aliases but
    must not connect the aliases in the join graph; otherwise pairwise ``<>``
    makes the graph complete and adds fragments that are cross products.

    Args:
        condition: A single conjunctive condition (SQL text).

    Returns:
        True for a top-level ``<>`` / ``!=`` comparison, False otherwise (including
        on parse errors).
    """
    try:
        parsed = sqlglot.parse_one(condition, read=_DIALECT)
        if isinstance(parsed, exp.Paren):
            parsed = parsed.this
        return isinstance(parsed, exp.NEQ)
    except Exception:
        return False


def _detect_pk_bearing_aliases(
    table_aliases: list[str],
    partition_key: str,
    condition_groups: list[dict],
    alias_to_table_map: dict[str, str],
    partition_key_source_table: str | None,
) -> set[str]:
    """Detect aliases that reference the partition key column in any condition.

    An alias is partition-key-bearing if the token ``alias.partition_key`` appears
    in any extracted condition, or if it belongs to the declared
    ``partition_key_source_table``. Aliases that never reference the partition key
    (dimension tables attached via FK joins) are not pk-bearing.

    Args:
        table_aliases: Aliases of the outer FROM clause.
        partition_key: The partition key column name.
        condition_groups: Extracted condition dicts (values are lists of condition
            strings, keys are aliases or alias tuples).
        alias_to_table_map: Mapping from alias to table name.
        partition_key_source_table: Operator-declared source table name or alias.

    Returns:
        Set of pk-bearing aliases.
    """
    # Literals blanked once per condition, so text inside them never counts as a reference
    all_conditions = [_strip_string_literals(cond) for group in condition_groups for conds in group.values() for cond in conds]
    pk_bearing = set()
    for alias in table_aliases:
        token = re.compile(rf"\b{re.escape(alias)}\.{re.escape(partition_key)}\b")
        if any(token.search(cond) for cond in all_conditions):
            pk_bearing.add(alias)
    if partition_key_source_table:
        if partition_key_source_table in table_aliases:
            pk_bearing.add(partition_key_source_table)
        else:
            pk_bearing.update(a for a in table_aliases if alias_to_table_map.get(a) == partition_key_source_table)
    return pk_bearing


def _key_condition_across_unjoined_aliases(
    table_aliases: list[str],
    partition_key: str,
    condition_groups: list[dict],
    partition_key_joins: dict[tuple[str, str], list[str]],
) -> str | None:
    """Return a condition that relates the partition keys of aliases that no key equijoin connects, or None.

    Variants join their tables on the partition key, which is a relaxation only if the query's tables are
    key-equal. A condition such as ``x.pk = y.pk + 1`` or ``(x.pk = y.pk OR y.flag = 1)`` between aliases that
    are not connected by ``<alias>.<pk> = <alias>.<pk>`` conditions states that their keys differ.
    """
    component = {alias: alias for alias in table_aliases}

    def find(alias: str) -> str:
        while component[alias] != alias:
            alias = component[alias]
        return alias

    for left, right in partition_key_joins:
        if left in component and right in component:
            component[find(left)] = find(right)
    tokens = {alias: re.compile(rf"\b{re.escape(alias)}\.{re.escape(partition_key)}\b") for alias in table_aliases}
    for group in condition_groups:
        for conditions in group.values():
            for condition in conditions:
                refs = _strip_string_literals(condition)
                if len({find(alias) for alias, token in tokens.items() if token.search(refs)}) > 1:
                    return condition
    return None


def extract_and_group_query_conditions(
    query, partition_key
) -> tuple[
    dict[str, list[str]],
    dict[tuple[str, str], list[str]],
    dict[tuple, list[str]],
    dict[str, list[str]],
    dict[tuple, list[str]],
    list[str],
    dict[str, str],
    dict[tuple[str, str], list[str]],
]:
    """
    Extracts all conditions from a query
    Splits it by distance functions, attributes and subqueries for the partition key
    """
    attribute_conditions: dict[str, list[str]] = {}  # {table_alias: [conditions(w/alias)]}
    distance_conditions: dict[tuple[str, str], list[str]] = defaultdict(list)  # {(table_alias1, table_alias2): [conditions]}
    other_functions: dict[tuple, list[str]] = defaultdict(list)  # {(table_alias1, ...): [conditions]}
    partition_key_conditions: dict[str, list[str]] = defaultdict(list)  # {table_alias: [conditions(w/alias)]}
    or_conditions: dict[tuple, list[str]] = defaultdict(list)  # {(table_alias1, table_alias2, ...): [conditions(w/alias)]}
    partition_key_joins: dict[tuple[str, str], list[str]] = defaultdict(list)  # Track PK joins for star detection

    # get tables
    tables = re.split(r"\b(?:FROM|WHERE)\b", query, flags=re.IGNORECASE)[1]
    tables = tables.split(",")
    tables = [x.strip() for x in tables]

    # Create mapping of aliases to table names
    alias_to_table_map: dict[str, str] = {}
    table_aliases = []

    for table_spec in tables:
        parts = re.split(r"\s+(?:AS\s+)?", table_spec, flags=re.IGNORECASE)
        if len(parts) >= 2:
            table_name = parts[0]
            alias = parts[-1]
        else:
            table_name = parts[0]
            alias = parts[0]

        table_aliases.append(alias)
        alias_to_table_map[alias] = table_name

    # warn if more than one table is used
    unique_tables = set(alias_to_table_map.values())
    if len(unique_tables) > 1:
        #  This may cause unexpected behavior if tables are not joined by partition key
        logger.debug(f"More than one table is used in the query ({', '.join(unique_tables)}).")

    # define emtpy list for attribute_conditions for each tablealias
    for ta in table_aliases:
        attribute_conditions[ta] = []

    # get all conditions from where clause
    condition_list: list[str] = extract_conjunctive_conditions(query)

    # Iterate through all conditions and sort them into table_conditions and distance_conditions
    for condition in condition_list:
        # Alias and column detection ignores string literals ('u.city_id' is not a column reference)
        condition_refs = _strip_string_literals(condition)

        # find partition_key join_conditions (exactly <alias>.<pk> = <alias>.<pk>) and track them
        if key_join := re.fullmatch(rf"(\w+)\.{re.escape(partition_key)}\s=\s(\w+)\.{re.escape(partition_key)}", condition_refs):
            left_alias, right_alias = key_join.groups()
            if left_alias in table_aliases and right_alias in table_aliases:
                partition_key_joins[(min(left_alias, right_alias), max(left_alias, right_alias))].append(condition)
            continue  # Skip adding to other conditions
        elif partition_key in condition_refs and (pk_alias := _partition_key_condition_alias(condition, partition_key, table_aliases)) is not None:
            # Partition key condition (depends on <alias>.<pk> alone) — store with alias intact
            partition_key_conditions[pk_alias].append(condition)
            continue

        # count how many distinct table aliases are in the condition
        aliases_present: set[str] = set()
        for alias in table_aliases:
            if f"{alias}." in condition_refs:
                aliases_present.add(alias)
        nr_alias_in_condition = len(aliases_present)

        # if only one table alias, it is an attribute condition — store with alias intact
        # Regex remap handles single-ref and multi-ref conditions correctly during reassembly
        if nr_alias_in_condition == 1 and "." in condition:
            alias = next(iter(aliases_present))
            attribute_conditions[alias].append(condition)
            continue

        # Multi-reference, multi-alias, or zero-alias conditions need alias substitution
        # Filter against outer FROM aliases to exclude inner subquery table references
        all_alias: set = set(_ALIAS_REFERENCE_RE.findall(condition_refs)) & set(table_aliases)
        parsed = sqlglot.parse_one(condition, read=_DIALECT)
        # Keyed by the outer aliases only: an alias of a subquery inside the condition is in no combination
        table_identifiers = tuple(sorted(all_alias)) or tuple(sorted({col.table for col in parsed.find_all(exp.Column) if col.table}))
        # AND/OR are exp.Func subclasses since sqlglot 30; only real function calls count here
        if any(not isinstance(func, exp.Connector) for func in parsed.find_all(exp.Func)):
            if len(all_alias) == 2:
                all_alias_list = sorted(all_alias)
                distance_conditions[(all_alias_list[0], all_alias_list[1])].append(condition)
                continue
            else:
                other_functions[table_identifiers].append(condition)
                continue

        elif parsed.find(exp.Or):
            or_conditions[table_identifiers].append(condition)
            continue
        else:
            if len(all_alias) == 2:
                distance_conditions[table_identifiers].append(condition)
                continue
            else:
                other_functions[table_identifiers].append(condition)
                continue

    return (
        attribute_conditions,
        distance_conditions,
        other_functions,
        partition_key_conditions,
        or_conditions,
        table_aliases,
        alias_to_table_map,
        partition_key_joins,
    )


def detect_partition_join_table(
    table_aliases: list[str],
    alias_to_table_map: dict[str, str],
    attribute_conditions: dict[str, list[str]],
    distance_conditions: dict[tuple[str, str], list[str]],
    partition_key_joins: dict[tuple[str, str], list[str]],
    partition_key: str,
    auto_detect_partition_join: bool = True,
    partition_join_table: str | None = None,
) -> str | None:
    """
    Detect partition-join table based on explicit specification or auto-detection patterns.

    Partition-join tables (formerly "p0 tables") are special tables that serve as central join
    points in star-schema patterns. They are automatically detected and handled specially
    to optimize query variant generation.

    Detection Process:
    1. **Explicit specification**: Tables can be marked as partition-join via partition_join_table parameter
       - Matches by alias first, then by table name
       - Only one partition-join table is used per query

    2. **Auto-detection** (when auto_detect_partition_join=True, default):
       a. Tables with names starting with 'p0' AND no attribute conditions
       b. Smart detection: Tables that join ALL other tables AND have ONLY partition key conditions

    Args:
        table_aliases: List of table aliases in the query
        alias_to_table_map: Mapping from alias to table name
        attribute_conditions: Conditions for each table alias
        distance_conditions: Distance conditions between table pairs
        partition_key_joins: Explicit partition key joins between tables
        partition_key: The partition key column name
        auto_detect_partition_join: Whether to auto-detect partition-join tables
        partition_join_table: Explicitly specified partition-join table alias or name

    Returns:
        The alias of the detected partition-join table, or None if no partition-join table is found

    Raises:
        None - function handles all edge cases gracefully
    """
    detected_partition_join_alias = None

    # First, check explicitly specified partition-join table if provided
    if partition_join_table:
        # Try to match by alias first, then by table name
        if partition_join_table in table_aliases:
            detected_partition_join_alias = partition_join_table
            logger.info(f"Using explicit partition-join table by alias: {partition_join_table}")
        else:
            # Try to match by table name
            for alias, table_name in alias_to_table_map.items():
                if table_name == partition_join_table:
                    detected_partition_join_alias = alias
                    logger.info(f"Using explicit partition-join table by name: {partition_join_table} -> alias {alias}")
                    break

            if not detected_partition_join_alias:
                logger.warning(f"Could not match partition-join table specification '{partition_join_table}' to any alias or table name")
                logger.warning(f"Available aliases: {table_aliases}")
                logger.warning(f"Available tables: {list(alias_to_table_map.values())}")

    # If no explicit partition-join specified and auto-detection is enabled
    if not detected_partition_join_alias and auto_detect_partition_join:
        candidates = []

        # 1. Check naming convention (p0_*)
        for alias in table_aliases:
            has_no_attrs = alias not in attribute_conditions or len(attribute_conditions.get(alias, [])) == 0
            table_name = alias_to_table_map.get(alias, "")
            is_p0_table = table_name.lower().startswith("p0")

            if has_no_attrs and is_p0_table:
                candidates.append((alias, "naming convention"))

        # 2. Smart detection: tables that join to all others with only PK conditions
        if len(table_aliases) > 2:  # Need at least 3 tables for star schema
            for alias in table_aliases:
                # Check if already a candidate
                if any(c[0] == alias for c in candidates):
                    continue

                # Check conditions - should only have partition key conditions
                has_only_pk_conditions = True
                for cond in attribute_conditions.get(alias, []):
                    if partition_key not in cond:
                        has_only_pk_conditions = False
                        break

                if has_only_pk_conditions:
                    # Count tables joined via partition key
                    joined_tables = set()

                    # Check explicit partition key joins
                    for (t1, t2), _ in partition_key_joins.items():
                        if t1 == alias:
                            joined_tables.add(t2)
                        elif t2 == alias:
                            joined_tables.add(t1)

                    # Check distance conditions for partition key joins
                    for (t1, t2), conds in distance_conditions.items():
                        if t1 == alias:
                            for cond in conds:
                                if f"{t1}.{partition_key}" in cond and f"{t2}.{partition_key}" in cond:
                                    joined_tables.add(t2)
                        elif t2 == alias:
                            for cond in conds:
                                if f"{t1}.{partition_key}" in cond and f"{t2}.{partition_key}" in cond:
                                    joined_tables.add(t1)

                    # Check if joins all other tables
                    expected_joins = len(table_aliases) - 1
                    if len(joined_tables) == expected_joins:
                        candidates.append((alias, "smart detection"))

        # Use first candidate found
        if candidates:
            detected_partition_join_alias, detection_method = candidates[0]
            logger.info(
                f"Auto-detected partition-join table via {detection_method}: {detected_partition_join_alias} -> {alias_to_table_map.get(detected_partition_join_alias, detected_partition_join_alias)}"
            )
            if len(candidates) > 1:
                logger.info(f"Multiple partition-join candidates found: {[c[0] for c in candidates]}. Using '{detected_partition_join_alias}'")

    return detected_partition_join_alias


def detect_partition_join_from_query(
    query: str,
    partition_key: str,
    auto_detect_partition_join: bool = True,
    partition_join_table: str | None = None,
) -> str | None:
    """
    Public wrapper to detect partition-join table from a SQL query.

    This function extracts query conditions and uses the internal partition-join detection
    logic to identify partition-join tables in the query.

    Args:
        query: SQL query to analyze
        partition_key: The partition key column name
        auto_detect_partition_join: Whether to auto-detect partition-join tables
        partition_join_table: Explicitly specified partition-join table alias or name

    Returns:
        The alias of the detected partition-join table, or None if no partition-join table is found
    """
    (
        attribute_conditions,
        distance_conditions,
        _other_functions,
        _partition_key_conditions,
        _or_conditions,
        table_aliases,
        alias_to_table_map,
        partition_key_joins,
    ) = extract_and_group_query_conditions(query, partition_key)

    return detect_partition_join_table(
        table_aliases,
        alias_to_table_map,
        attribute_conditions,
        distance_conditions,
        partition_key_joins,
        partition_key,
        auto_detect_partition_join,
        partition_join_table,
    )


# A single-quoted SQL string literal ('' is an escaped quote inside it)
# String literals and double-quoted identifiers: alias detection and renaming must skip both, and a quote of
# one kind inside the other (an apostrophe in "user's") must not be read as the start of a literal
_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'" + r'|"(?:[^"]|"")*"')


def _strip_string_literals(text: str) -> str:
    """Empty every string literal (and quoted identifier) so that alias and column detection cannot match inside one."""
    return _STRING_LITERAL_RE.sub(lambda m: m.group(0)[0] * 2, text)


def _sub_outside_literals(pattern: str, repl: str | Callable[[re.Match[str]], str], text: str) -> str:
    """``re.sub`` that leaves string literals and quoted identifiers untouched (alias renaming must not rewrite ``'u.city'``)."""
    parts = []
    pos = 0
    for literal in _STRING_LITERAL_RE.finditer(text):
        parts.append(re.sub(pattern, repl, text[pos : literal.start()]))
        parts.append(literal.group(0))
        pos = literal.end()
    parts.append(re.sub(pattern, repl, text[pos:]))
    return "".join(parts)


def _rename_aliases(text: str, mapping: dict[str, str], qualified_only: bool = False) -> str:
    """
    Rename table aliases in a single pass.

    Renaming one alias after the other is wrong when an input alias already looks like
    an output alias (e.g. ``{"a": "t1", "t1": "t2"}`` would turn ``a.x < t1.x`` into
    ``t2.x < t2.x``). A single regex pass never renames a replacement again.

    Args:
        text: SQL fragment to rewrite.
        mapping: Original alias -> new alias.
        qualified_only: If True, only rename aliases followed by a dot (``alias.column``).

    Returns:
        The rewritten fragment.
    """
    if not mapping:
        return text
    names = "|".join(re.escape(name) for name in sorted(mapping, key=len, reverse=True))
    end = r"(?=\.)" if qualified_only else r"\b"
    return _sub_outside_literals(rf"\b({names}){end}", lambda m: mapping[m.group(1)], text)


def _build_select_clause(
    strip_select: bool,
    original_select_clause: str | None,
    table_aliases: list[str],
    original_to_new_alias_mapping: dict[str, str],
    partition_key: str,
    partition_join_alias: str | None = None,
    geometry_column: str | None = None,
    partition_key_source_alias: str | None = None,
) -> str:
    """
    Build the SELECT clause for a partial query.

    Args:
        strip_select: If True, use stripped SELECT (partition key only)
        original_select_clause: Original SELECT clause expressions if available
        table_aliases: List of new table aliases in the partial query (e.g., ['t1', 't2'])
        original_to_new_alias_mapping: Mapping from original aliases to new aliases
        partition_key: The partition key column name
        partition_join_alias: Alias of the partition-join table if present (e.g., 'p1')
        geometry_column: If set, use this column instead of partition_key in SELECT (for spatial queries)
        partition_key_source_alias: If set, use this alias for the partition key SELECT instead of
            table_aliases[0]. Used when not all tables have the partition key column.

    Returns:
        Complete SELECT clause string (with SELECT keyword)
    """
    if strip_select or original_select_clause is None:
        # Determine which column to select
        select_column = geometry_column if geometry_column else partition_key

        # For partition-join queries, prefer selecting from the partition-join table
        if partition_join_alias:
            return f"SELECT DISTINCT {partition_join_alias}.{select_column}"
        elif partition_key_source_alias:
            return f"SELECT DISTINCT {partition_key_source_alias}.{select_column}"
        else:
            # Default behavior: select only partition key from first table
            return f"SELECT DISTINCT {table_aliases[0]}.{select_column}"

    # Preserve original SELECT clause with alias mapping
    try:
        # Replace original aliases with new aliases in the SELECT clause (e.g., "cd.pdb_id" -> "t1.pdb_id")
        mapped_select_clause = _rename_aliases(original_select_clause, original_to_new_alias_mapping, qualified_only=True)

        return f"SELECT {mapped_select_clause}"
    except Exception as e:
        logger.warning(f"Failed to map SELECT clause aliases: {e}. Falling back to stripped SELECT.")
        return f"SELECT DISTINCT {table_aliases[0]}.{partition_key}"


def _build_spatial_grouped_query(
    table_aliases: list[str],
    table_list_with_alias: list[str],
    where_conditions: list[str],
    geometry_column: str,
) -> str:
    """
    Build a query selecting geometry from every alias as separate columns.

    For single-alias variants, returns a standard SELECT DISTINCT with one geometry column.
    For multi-alias variants, selects each alias's geometry as a separate column
    (geom_1, geom_2, ...) so the caller can convert each to an H3 cell independently
    and store them as grouped match sets (frozenset of cell IDs per row).

    PostGIS handlers (BBox) that need a single geometry column handle the flattening
    internally in their ``set_cache_lazy()`` method.

    Args:
        table_aliases: List of table aliases in the variant (e.g., ['t1', 't2'])
        table_list_with_alias: List of "table AS alias" strings (e.g., ['pois AS t1', 'pois AS t2'])
        where_conditions: List of WHERE clause conditions
        geometry_column: Geometry column name (e.g., 'geom')

    Returns:
        Complete SQL query string (without trailing semicolon)
    """
    from_clause = ", ".join(table_list_with_alias)
    where_clause = f" WHERE {' AND '.join(where_conditions)}" if where_conditions else ""

    if len(table_aliases) <= 1:
        # Single-alias: standard SELECT DISTINCT
        alias = table_aliases[0] if table_aliases else "t1"
        return f"SELECT DISTINCT {alias}.{geometry_column} FROM {from_clause}{where_clause}"

    # Multi-alias: select each alias's geometry as a separate column
    select_cols = []
    for i, alias in enumerate(table_aliases, 1):
        select_cols.append(f"{alias}.{geometry_column} AS {geometry_column}_{i}")
    return f"SELECT DISTINCT {', '.join(select_cols)} FROM {from_clause}{where_clause}"


def generate_partial_queries(
    query: str,
    partition_key: str,
    min_component_size: int = 1,
    follow_graph: bool = True,
    keep_all_attributes: bool = True,
    other_functions_as_distance_conditions: bool = True,
    auto_detect_partition_join: bool = True,
    max_component_size: int | None = None,
    partition_join_table: str | None = None,
    warn_no_partition_key: bool = True,
    strip_select: bool = True,
    skip_partition_key_joins: bool = False,
    geometry_column: str | None = None,
    pre_clean_select_clause: str | None = None,
    partition_key_source_table: str | None = None,
    max_conditions_removed: int | None = None,
    protected_patterns: list[str] | None = None,
) -> list[str]:
    """
    This function takes a query and returns the list of all possible partial queries.
    Args:
        query: str: The query to be split
        partition_key: str: The identifier of the search space
        min_component_size: int: The minimum number of tables in the partial queries (connected components)
        follow_graph: bool: If True, only generate variants from tables that form connected subgraphs via
            multi-table predicates (e.g., distance conditions, non-equijoin conditions between tables).
            If False, generate all possible combinations of tables regardless of connectivity
        keep_all_attributes: bool: If True, the function will only return partial queries with the original attributes.
            If False, it will return also partial queries with fewer attributes
        other_functions_as_distance_conditions: bool: Whether to treat other functions as distance conditions
        auto_detect_partition_join: bool: If True, automatically detect partition-join tables based on pattern
            (joins all tables with only partition key conditions). If False, only use partition_join_table
        max_component_size: int: Maximum number of tables in generated variants (excluding partition-join)
        partition_join_table: str: Explicit table alias or name to treat as the partition-join table.
            Only one partition-join table is allowed per query
        warn_no_partition_key: bool: If True, emit warnings for tables not using the partition key
        strip_select: bool: If True (default), strip SELECT clause to only select partition keys.
            If False, preserve original SELECT clause with proper alias mapping for partial queries.
        skip_partition_key_joins: bool: If True, skip generating partition_key equijoin conditions between tables.
            Used for spatial queries where tables are linked by distance conditions, not equijoins.
        geometry_column: str | None: If set, use this geometry column instead of partition_key in SELECT clause.
            Used for spatial cache handlers (H3, BBox) where the SELECT needs the geometry column.
        pre_clean_select_clause: str | None: Pre-extracted SELECT clause from before clean_query() replaces
            SELECT with *. When provided, this is used to preserve the original SELECT clause in partial queries
            when strip_select=False.
        partition_key_source_table: str | None: Table name that contains the partition key column.
            When set, only fragment variants that include this table are generated, and the SELECT clause
            references the correct alias for this table. Required when skip_partition_key_joins=True
            and not all tables have the partition key column (e.g., fact + dimension table queries).
            Can be a table name (e.g., "pois") or a specific alias (e.g., "p1"). When an alias
            is provided, only variants containing that exact alias are generated — this is
            essential for self-join queries where multiple aliases map to the same table but
            variants must consistently select from the same alias (e.g., spatial queries where
            each variant must store geometry cells for the same fact alias).

    Returns:
        List[str]: List of all possible partial queries

    """

    # init variables
    ret: list[str] = []  # List of all possible partial queries for return

    # Extract original SELECT clause if strip_select=False.
    # Use pre_clean_select_clause if provided (e.g., extracted before clean_query replaces SELECT with *).
    original_select_clause = pre_clean_select_clause
    if not strip_select and original_select_clause is None:
        try:
            parsed_query = sqlglot.parse_one(query, read=_DIALECT)
            if parsed_query and parsed_query.find(exp.Select):
                select_expr = parsed_query.find(exp.Select)
                if select_expr and select_expr.expressions:
                    # Extract SELECT expressions (columns) without the SELECT keyword
                    original_select_clause = ", ".join(expr.sql(dialect=_DIALECT) for expr in select_expr.expressions)
        except Exception as e:
            logger.warning(f"Failed to extract original SELECT clause: {e}. Falling back to stripped SELECT.")
            original_select_clause = None

    (
        attribute_conditions,
        distance_conditions,
        other_functions,
        partition_key_conditions,
        or_conditions,
        table_aliases,
        alias_to_table_map,
        partition_key_joins,
    ) = extract_and_group_query_conditions(query, partition_key)

    if not skip_partition_key_joins:
        unjoined = _key_condition_across_unjoined_aliases(table_aliases, partition_key, [distance_conditions, other_functions, or_conditions], partition_key_joins)
        if unjoined is not None:
            logger.warning(
                f"Query relates the partition keys of its tables by '{unjoined}', not by key equality; variants join their tables "
                "on the partition key and would drop rows. Returning no variants; execute the query unchanged."
            )
            return []

    # Detect partition-join tables - special tables used for partition key joins
    # These tables are excluded from variant generation and re-added to each variant
    detected_partition_join_alias = detect_partition_join_table(
        table_aliases,
        alias_to_table_map,
        attribute_conditions,
        distance_conditions,
        partition_key_joins,
        partition_key,
        auto_detect_partition_join,
        partition_join_table,
    )

    # The partition-join table is renamed to p1, which a correlated subquery defining that name would capture
    if detected_partition_join_alias and (captured := _subquery_alias_conflict(query, _PARTITION_JOIN_ALIAS_RE)) is not None:
        logger.warning(
            f"A subquery defines '{captured}', which the renaming of the partition-join table in the variants would capture. "
            "Returning no variants; execute the query unchanged."
        )
        return []

    # Dimension-table attachment: when the query joins a dimension table via an
    # attachment join (alias.partition_key = other_alias.other_column), restrict
    # variant generation to combinations containing a pk-bearing alias, inject
    # pk-equijoins only between pk-bearing aliases, and SELECT from a pk-bearing
    # alias. Gated on the attachment-join pattern so all other workloads produce
    # byte-identical variants.
    has_attachment_join = any(
        _is_partition_key_fk_join(cond, partition_key, table_aliases) for conds in distance_conditions.values() for cond in conds
    )
    # The pk-bearing restriction used to be gated on the attachment-join pattern (a pk
    # equijoin), so a dimension attached by any OTHER predicate -- a spatial join such as
    # ST_DWithin(t.pickup_geom, p.geom, 200) -- was not covered, and the generator emitted
    # fragments whose only relation lacks the partition key:
    #     SELECT DISTINCT t1.trip_id FROM osm_pois AS t1 WHERE t1.poi_type = 'museum'
    # Such a fragment cannot be populated. The rule now: whenever the pk-bearing aliases are
    # known (from alias.partition_key in a condition, or from the declared
    # partition_key_source_table) and are a strict subset of the aliases, every fragment
    # keeps a pk-bearing relation -- with the join predicate that attaches the dimension --
    # and selects the key from it. Queries in which no alias is known to bear the key, or
    # all are, are untouched and keep producing byte-identical variants.
    pk_bearing_aliases: set[str] = _detect_pk_bearing_aliases(
        table_aliases,
        partition_key,
        [attribute_conditions, distance_conditions, other_functions, or_conditions, partition_key_conditions, partition_key_joins],
        alias_to_table_map,
        partition_key_source_table,
    )
    restrict_to_pk_bearing = (
        bool(pk_bearing_aliases)
        and pk_bearing_aliases != set(table_aliases)
        and not detected_partition_join_alias
        and (has_attachment_join or partition_key_source_table is not None)
    )

    # Emit warnings for tables not using partition key if requested
    # Skip warning in spatial mode — partition_key is a namespace, not a column
    # Skip warning for single-table queries — partition key is in SELECT, not WHERE
    if warn_no_partition_key and not geometry_column and len(table_aliases) > 1:
        for alias in table_aliases:
            if alias == detected_partition_join_alias:
                continue  # Partition-join tables are expected to use partition key

            # Check if this table uses the partition key
            uses_partition_key = False

            # Check in attribute conditions
            for cond in attribute_conditions.get(alias, []):
                if partition_key in cond:
                    uses_partition_key = True
                    break

            # Check in distance conditions
            if not uses_partition_key:
                for (t1, t2), conds in distance_conditions.items():
                    if t1 == alias or t2 == alias:
                        for cond in conds:
                            if partition_key in cond:
                                uses_partition_key = True
                                break
                    if uses_partition_key:
                        break

            # Check in partition key joins
            if not uses_partition_key:
                for (t1, t2), _conds in partition_key_joins.items():
                    if t1 == alias or t2 == alias:
                        uses_partition_key = True
                        break

            if not uses_partition_key:
                table_name = alias_to_table_map.get(alias, alias)
                if partition_key_source_table and not detected_partition_join_alias:
                    if table_name == partition_key_source_table:
                        # Source table has the PK column but doesn't reference it in conditions
                        # (only in SELECT). Expected when it's the sole partition table with no partition-join.
                        logger.info(
                            f"Table '{alias}' ({table_name}) does not reference partition key "
                            f"'{partition_key}' in conditions (partition key source table)"
                        )
                    else:
                        # Check if this table is connected to any source-table alias via joins
                        source_aliases = {a for a, t in alias_to_table_map.items() if t == partition_key_source_table}
                        connected_to_source = False
                        for (a1, a2) in distance_conditions:
                            if (a1 == alias and a2 in source_aliases) or (a2 == alias and a1 in source_aliases):
                                connected_to_source = True
                                break
                        if not connected_to_source:
                            for keys in other_functions:
                                if alias in keys and any(sa in keys for sa in source_aliases):
                                    connected_to_source = True
                                    break
                        if connected_to_source:
                            # Dimension table connected to the source table via join
                            logger.info(
                                f"Table '{alias}' ({table_name}) does not have partition key "
                                f"'{partition_key}' (dimension table joined to '{partition_key_source_table}')"
                            )
                        else:
                            # Not connected to source — genuine warning
                            logger.warning(
                                f"Table '{alias}' ({table_name}) does not use partition key '{partition_key}'"
                            )
                else:
                    # No source table context — keep original warning
                    logger.warning(
                        f"Table '{alias}' ({table_name}) does not use partition key '{partition_key}'"
                    )

    # Filter aliases for variant generation - always exclude partition-join table
    if detected_partition_join_alias:
        aliases_for_variants = [a for a in table_aliases if a != detected_partition_join_alias]
    else:
        aliases_for_variants = table_aliases

    # Filter distance conditions to exclude partition-join table
    distance_conditions_filtered = {}
    if detected_partition_join_alias:
        for (alias1, alias2), conditions in distance_conditions.items():
            if alias1 != detected_partition_join_alias and alias2 != detected_partition_join_alias:
                distance_conditions_filtered[(alias1, alias2)] = conditions
    else:
        distance_conditions_filtered = distance_conditions

    # Pairs related only by inequalities (p1.id <> p2.id) are not graph edges; their
    # conditions are still added to every fragment that contains both aliases.
    join_graph_edges = [pair for pair, conds in distance_conditions_filtered.items() if not all(_is_inequality_condition(c) for c in conds)]

    # Get all possible combinations of tables (grouped by number of tables in the tuple)
    query_combinations = generate_tuples(
        join_graph_edges,
        aliases_for_variants,
        min_component_size,
        follow_graph,
        max_component_size if max_component_size else 15,  # Default max
    )

    all_query_combinations = []
    for v in query_combinations.values():
        all_query_combinations.extend(v)

    # Filter out combinations that don't include the partition key source table/alias.
    # Skip this when a partition-join table is detected — the partition-join mechanism
    # already handles SELECT correctly and re-adds the fact table to all variants.
    #
    # partition_key_source_table can be either:
    # - A table NAME (e.g., "pois") — filters to combinations containing any alias of that table
    # - An ALIAS (e.g., "p1") — filters to combinations containing that specific alias.
    #   Useful for fact+dimension queries where only one table has the partition key.
    if partition_key_source_table and not detected_partition_join_alias:
        if partition_key_source_table in table_aliases:
            # It's an alias — filter to combinations containing this specific alias
            _pks_alias = partition_key_source_table
            all_query_combinations = [
                combo for combo in all_query_combinations
                if _pks_alias in combo
            ]
        else:
            # It's a table name — filter to combinations containing any alias of this table
            source_aliases = {alias for alias, table in alias_to_table_map.items() if table == partition_key_source_table}
            all_query_combinations = [
                combo for combo in all_query_combinations
                if any(alias in source_aliases for alias in combo)
            ]

    # Attachment-join queries: drop combinations without any pk-bearing alias —
    # a variant consisting only of dimension tables cannot produce partition keys.
    if restrict_to_pk_bearing:
        all_query_combinations = [combo for combo in all_query_combinations if any(alias in pk_bearing_aliases for alias in combo)]

    # Make sure Table conditions are sorted
    for key in attribute_conditions.keys():
        attribute_conditions[key].sort()

    # Create all possible partial queries based on query_combinations and table_conditions
    # Each loop iteration creates a new partial query
    for combination in all_query_combinations:
        if keep_all_attributes:
            table_conditions_vaiants = [attribute_conditions]
        elif max_conditions_removed is not None:
            table_conditions_vaiants = remove_k_conditions(attribute_conditions, max_removed=max_conditions_removed, protected_patterns=protected_patterns)
        else:
            table_conditions_vaiants = remove_k_conditions(attribute_conditions, protected_patterns=protected_patterns)  # default k=1

        # If multiple variants of table conditions are available, create a partial query for each variant
        for var_attribute_conditions in table_conditions_vaiants:
            new_table_list = []  # List of all table aliases in this partial query

            # Put table condition keys in the right order based on table conditions item lists
            table_conditions_keys = sorted(
                [y for y in var_attribute_conditions.keys() if y in combination],
                key=lambda x: "".join(var_attribute_conditions[x]),
            )
            if len(table_conditions_keys) == 0:
                continue

            # Filter distance conditions that are relevant for the current combination
            relvant_conditions_for_combination: list[str] = []
            for x in distance_conditions.keys():
                if x[0] in combination and x[1] in combination:
                    dcond: list[str] = distance_conditions[x]
                    relvant_conditions_for_combination.extend(dcond)

            if other_functions_as_distance_conditions:
                for x in other_functions.keys():
                    if all(key in combination for key in x):
                        ocond: list[str] = other_functions[x]
                        relvant_conditions_for_combination.extend(ocond)

            if or_conditions:
                for x in or_conditions.keys():
                    if all(key in combination for key in x):
                        orcond: list[str] = or_conditions[x]
                        relvant_conditions_for_combination.extend(orcond)

            relvant_conditions_for_combination.sort()

            # Build the query
            query_where: list[str] = []
            new_alias_by_key = {key: f"t{idx}" for idx, key in enumerate(table_conditions_keys, start=1)}  # Enumerate table aliases
            for table_condition_key in table_conditions_keys:
                table_alias = new_alias_by_key[table_condition_key]
                new_table_list.append(table_alias)
                query_where.extend([_sub_outside_literals(rf'\b{re.escape(table_condition_key)}\.', f'{table_alias}.', x) for x in var_attribute_conditions[table_condition_key]])

            # set the correct table aliases in the distance conditions (in one pass, input aliases may be named t<N>)
            relvant_conditions_for_combination = [_rename_aliases(cc, new_alias_by_key) for cc in relvant_conditions_for_combination]

            # Add distance conditions to the query
            for rdist in relvant_conditions_for_combination:
                query_where.append(rdist)

            # Add join conditions for given partition_key (skip for spatial queries).
            # For attachment-join queries only pk-bearing aliases carry the partition
            # key column — dimension tables connect via their original FK joins.
            if not skip_partition_key_joins:
                if restrict_to_pk_bearing:
                    join_aliases = [f"t{idx + 1}" for idx, key in enumerate(table_conditions_keys) if key in pk_bearing_aliases]
                else:
                    join_aliases = new_table_list
                for i in range(1, len(join_aliases)):
                    for j in range(i + 1, len(join_aliases) + 1):
                        query_where.append(f"{join_aliases[i - 1]}.{partition_key} = {join_aliases[j - 1]}.{partition_key}")

            # Build table list with correct table names from alias_to_table_map
            new_table_list_with_alias = []
            original_to_new_alias_mapping = {}
            for i, table_condition_key in enumerate(table_conditions_keys):
                original_table = alias_to_table_map.get(table_condition_key, table_condition_key)
                new_alias = f"t{i + 1}"
                new_table_list_with_alias.append(f"{original_table} AS {new_alias}")
                # Build mapping from original alias to new alias for SELECT clause mapping
                original_to_new_alias_mapping[table_condition_key] = new_alias

            # Resolve partition_key_source_alias: find the new alias that maps to the source table/alias
            pk_source_alias: str | None = None
            if partition_key_source_table:
                if partition_key_source_table in original_to_new_alias_mapping:
                    # Source is an alias — resolve directly
                    pk_source_alias = original_to_new_alias_mapping[partition_key_source_table]
                else:
                    # Source is a table name — find any alias that maps to it
                    for orig_alias, new_alias in original_to_new_alias_mapping.items():
                        if alias_to_table_map.get(orig_alias, orig_alias) == partition_key_source_table:
                            pk_source_alias = new_alias
                            break
            if pk_source_alias is None and restrict_to_pk_bearing:
                # Attachment-join queries: SELECT from the first pk-bearing alias of
                # the variant (deterministic via table_conditions_keys order).
                for key in table_conditions_keys:
                    if key in pk_bearing_aliases:
                        pk_source_alias = original_to_new_alias_mapping[key]
                        break

            # Re-add partition-join table if one was detected
            if detected_partition_join_alias:
                # ONLY create variant with partition-join table re-added
                # (no base variant without partition-join for star-schema queries)
                partition_join_table_name = alias_to_table_map.get(detected_partition_join_alias, detected_partition_join_alias)
                # Use p1 as default alias for partition-join table (for backward compatibility)
                # but check for conflicts and use alternative if needed
                # Every original table is either remapped to a t<N> variant alias or is the
                # partition-join table itself (re-added here). So the original input aliases
                # never survive into the variant, and only the output aliases (t1..tN) can
                # actually collide with the hub alias. Checking the *input* aliases would
                # divert correct queries to a fallback alias and make the variant hash
                # depend on irrelevant alias choices in the source query.
                partition_join_new_alias = "p1"
                if partition_join_new_alias in new_table_list:
                    # Defensive only — p1 never collides with t-prefixed variant aliases.
                    # Fallback must be deterministic across processes: Python's built-in
                    # hash() is salted per-process (PYTHONHASHSEED) and would yield
                    # non-reproducible cache hashes, so we scan for the next free p<N>.
                    n = 2
                    while f"p{n}" in new_table_list:
                        n += 1
                    partition_join_new_alias = f"p{n}"
                partition_join_table_spec = f"{partition_join_table_name} AS {partition_join_new_alias}"
                # Add partition-join alias mapping
                original_to_new_alias_mapping[detected_partition_join_alias] = partition_join_new_alias

                # Build combined table list
                combined_table_list = new_table_list_with_alias + [partition_join_table_spec]

                # Add joins from each table to partition-join table
                partition_join_joins = []
                if skip_partition_key_joins:
                    # Spatial mode: re-add original distance/spatial conditions
                    # between partition-join table and each variant table
                    for orig_alias in table_conditions_keys:
                        new_alias = original_to_new_alias_mapping[orig_alias]
                        for (a1, a2), conds in distance_conditions.items():
                            if (a1 == detected_partition_join_alias and a2 == orig_alias) or \
                               (a2 == detected_partition_join_alias and a1 == orig_alias):
                                for cond in conds:
                                    mapped = _rename_aliases(cond, {detected_partition_join_alias: partition_join_new_alias, orig_alias: new_alias})
                                    partition_join_joins.append(mapped)
                        # Also re-add other_functions between partition-join and variant tables
                        for keys, oconds in other_functions.items():
                            if detected_partition_join_alias in keys and orig_alias in keys:
                                for cond in oconds:
                                    mapped = _rename_aliases(cond, {detected_partition_join_alias: partition_join_new_alias, orig_alias: new_alias})
                                    partition_join_joins.append(mapped)
                else:
                    for table_alias in new_table_list:
                        partition_join_joins.append(f"{table_alias}.{partition_key} = {partition_join_new_alias}.{partition_key}")

                # Add any partition-join table conditions if they exist
                partition_join_conditions_list = []
                if detected_partition_join_alias in attribute_conditions:
                    for cond in attribute_conditions[detected_partition_join_alias]:
                        partition_join_conditions_list.append(_sub_outside_literals(rf'\b{re.escape(detected_partition_join_alias)}\.', f'{partition_join_new_alias}.', cond))
                # Also include single-table other_functions that only reference the partition-join table
                for keys, oconds in other_functions.items():
                    if len(keys) == 1 and keys[0] == detected_partition_join_alias:
                        for cond in oconds:
                            mapped_cond = _sub_outside_literals(rf'\b{re.escape(detected_partition_join_alias)}\b', partition_join_new_alias, cond)
                            partition_join_conditions_list.append(mapped_cond)

                # Build the combined query with partition-join table
                # IMPORTANT: Remove direct joins between tables when partition-join is present
                # Only keep attribute conditions and distance conditions, not partition key joins
                query_where_without_pk_joins = []
                for condition in query_where:
                    # Check for partition key equality joins between tables
                    # Pattern: table1.partition_key = table2.partition_key
                    is_pk_join = False
                    if "=" in condition and partition_key in condition:
                        # Split on = and check both sides contain table.partition_key pattern
                        parts = condition.split("=")
                        if len(parts) == 2:
                            left_side = parts[0].strip()
                            right_side = parts[1].strip()
                            # Check if both sides are table.partition_key references
                            left_match = re.match(rf"^t\d+\.{re.escape(partition_key)}$", left_side)
                            right_match = re.match(rf"^t\d+\.{re.escape(partition_key)}$", right_side)
                            if left_match and right_match:
                                is_pk_join = True

                    if is_pk_join:
                        # This is a partition key join between tables, skip it
                        continue
                    # Keep all other conditions (attribute conditions, distance conditions, etc.)
                    query_where_without_pk_joins.append(condition)

                combined_where = query_where_without_pk_joins + partition_join_joins + partition_join_conditions_list
                select_clause = _build_select_clause(
                    strip_select, original_select_clause, new_table_list, original_to_new_alias_mapping, partition_key, partition_join_new_alias, geometry_column
                )
                q_with_partition_join = f"{select_clause} FROM {', '.join(combined_table_list)} WHERE {' AND '.join(combined_where)}"
                ret.append(q_with_partition_join)

                # If there are partition key conditions (like IN subqueries), create variants
                # Flatten partition_key_conditions dict for combinatorial generation
                all_pk_conditions_pj = [(alias, cond) for alias, conds in partition_key_conditions.items() for cond in conds]
                if all_pk_conditions_pj:
                    # For partition-join tables with partition key conditions, apply them to the partition-join alias
                    for i in range(1, len(all_pk_conditions_pj) + 1):
                        for comb in itertools.combinations(all_pk_conditions_pj, i):
                            query_where_comb = combined_where.copy()
                            for orig_alias, subquery in comb:
                                pj_target: str | None = partition_join_new_alias
                                if skip_partition_key_joins and orig_alias != detected_partition_join_alias:
                                    # Without key joins each alias has its own key: the condition stays on its alias
                                    pj_target = new_alias_by_key.get(orig_alias)
                                    if pj_target is None:
                                        continue
                                remapped = _sub_outside_literals(rf'\b{re.escape(orig_alias)}\.', f'{pj_target}.', subquery)
                                query_where_comb.append(remapped)
                            # Build WHERE clause only if conditions exist
                            select_clause = _build_select_clause(
                                strip_select, original_select_clause, new_table_list, original_to_new_alias_mapping, partition_key, partition_join_new_alias, geometry_column
                            )
                            if query_where_comb:
                                q = f"{select_clause} FROM {', '.join(combined_table_list)} WHERE {' AND '.join(query_where_comb)}"
                            else:
                                q = f"{select_clause} FROM {', '.join(combined_table_list)}"
                            ret.append(q)
            else:
                # Normal case without p0 exclusion
                if geometry_column and len(new_table_list) > 1:
                    # Spatial multi-alias: separate geometry columns per alias for grouped match sets
                    q = _build_spatial_grouped_query(new_table_list, new_table_list_with_alias, query_where, geometry_column)
                else:
                    # Build WHERE clause only if conditions exist
                    select_clause = _build_select_clause(strip_select, original_select_clause, new_table_list, original_to_new_alias_mapping, partition_key, None, geometry_column, pk_source_alias)
                    if query_where:
                        q = f"{select_clause} FROM {', '.join(new_table_list_with_alias)} WHERE {' AND '.join(query_where)}"
                    else:
                        q = f"{select_clause} FROM {', '.join(new_table_list_with_alias)}"
                ret.append(q)

            # Flatten partition_key_conditions for combinatorial generation
            all_pk_conditions = [(alias, cond) for alias, conds in partition_key_conditions.items() for cond in conds]
            # Without key joins, variants without the partition-join table would select another table's key
            if all_pk_conditions and not (skip_partition_key_joins and detected_partition_join_alias):
                # Create variants of the query with partition key conditions
                for i in range(1, len(all_pk_conditions) + 1):
                    for comb in itertools.combinations(all_pk_conditions, i):
                        query_where_comb = query_where.copy()
                        for orig_alias, subquery in comb:
                            remap_target: str | None
                            if skip_partition_key_joins:
                                # Without key joins each alias has its own key: the condition restricts its own alias
                                # only, and a variant without that alias does not take it
                                remap_target = new_alias_by_key.get(orig_alias)
                                if remap_target is None:
                                    continue
                            elif restrict_to_pk_bearing:
                                # Attach the pk condition to its own alias (or the
                                # variant's pk-bearing SELECT alias), never to a
                                # dimension alias that lacks the pk column.
                                remap_target = original_to_new_alias_mapping.get(orig_alias) or pk_source_alias or new_table_list[0]
                            else:
                                remap_target = new_table_list[0]
                            remapped = _sub_outside_literals(rf'\b{re.escape(orig_alias)}\.', f'{remap_target}.', subquery)
                            query_where_comb.append(remapped)
                        if geometry_column and len(new_table_list) > 1:
                            # Spatial multi-alias: separate geometry columns per alias for grouped match sets
                            q = _build_spatial_grouped_query(new_table_list, new_table_list_with_alias, query_where_comb, geometry_column)
                        else:
                            # Build WHERE clause only if conditions exist
                            select_clause = _build_select_clause(
                                strip_select, original_select_clause, new_table_list, original_to_new_alias_mapping, partition_key, None, geometry_column, pk_source_alias
                            )
                            if query_where_comb:
                                q = f"{select_clause} FROM {', '.join(new_table_list_with_alias)} WHERE {' AND '.join(query_where_comb)}"
                            else:
                                q = f"{select_clause} FROM {', '.join(new_table_list_with_alias)}"
                        ret.append(q)

    # Add also the subqueries of `pk IN (SELECT ...)` conditions as variants of their own. Without key joins they list
    # the keys of their own alias, which are the query's keys only for the alias whose key the variants select.
    for pk_alias, pk_conds in partition_key_conditions.items():
        if skip_partition_key_joins and not (
            len(table_aliases) == 1
            or pk_alias == detected_partition_join_alias
            or (not detected_partition_join_alias and partition_key_source_table in (pk_alias, alias_to_table_map.get(pk_alias)))
        ):
            continue
        for partition_key_part in pk_conds:
            ret.extend(_partition_key_subqueries(partition_key_part, table_aliases))

    # Process each query with sqlglot, skipping unparseable variants
    result = []
    for q in ret:
        try:
            parsed = sqlglot.parse_one(q, read=_DIALECT)
            simplified = sqlglot.optimizer.simplify.simplify(parsed)
            # The tree is discarded after rendering: without copy=False the generator deep-copies it first, which for
            # a statement with a long IN list was most of a lookup's time (copy only protects the caller's tree, the
            # text is the same)
            sql_result = simplified.sql(dialect=_DIALECT, copy=False)
            result.append(sql_result)
        except Exception:
            # If parsing fails, skip this variant
            logger.error(f"Failed to parse query: {q}")
            continue

    return result


def is_distance_function(condition: str) -> bool:
    if re.match(
        # r"\w*\([a-zA-Z0-9_\.]*[,\+]\s*[a-zA-Z0-9_\.]*\)", condition
        r"\w*\(.*[,\+].*\)",
        condition,
    ):  # TODO make more robust
        return True
    else:
        return False


_BUCKET_COMPARISONS: dict[type[exp.Expr], type[exp.Expr]] = {exp.LT: exp.GT, exp.LTE: exp.GTE, exp.GT: exp.LT, exp.GTE: exp.LTE}  # operator -> mirrored
_RADIUS_FUNCTIONS = frozenset({"ST_DWITHIN", "ST_DFULLYWITHIN"})  # true for every radius above the one given


def _bucket_bound(value: Decimal, bucket_steps: Decimal, up: bool) -> exp.Expr | None:
    """Round a non-negative bound to the bucket grid, up to the next boundary or down to the previous one.

    Decimal arithmetic and exact formatting: float division (1.7 // 0.1 * 0.1 = 1.7000000000000002) or printing
    with few significant digits (1234567.5 -> 1.23457e+06) could move a bound past its value and tighten it.
    Returns None (bound left unchanged) if the quotient exceeds Decimal's precision (e.g. 1e30 with step 1).
    """
    try:
        floor = (value // bucket_steps) * bucket_steps
    except InvalidOperation:
        return None
    bound = floor + bucket_steps if up and floor != value else floor
    return exp.Literal.number(format(bound.normalize(), "f"))


def _signed_bucket_bound(value: Decimal, bucket_steps: Decimal, up: bool) -> exp.Expr | None:
    """_bucket_bound for any sign: a negative bound is the mirrored non-negative one (rounding up becomes down)."""
    if value >= 0:
        return _bucket_bound(value, bucket_steps, up)
    bound = _bucket_bound(-value, bucket_steps, not up)
    if bound is None or Decimal(bound.this) == 0:
        return bound
    return exp.Neg(this=bound)


def _numeric_literal(node: exp.Expr, allow_negative: bool = False) -> Decimal | None:
    """The exact value of a numeric literal, else None. Negative values (-5) only with allow_negative."""
    if isinstance(node, exp.Paren):
        return _numeric_literal(node.this, allow_negative)
    if allow_negative and isinstance(node, exp.Neg):
        value = _numeric_literal(node.this)
        return None if value is None else -value
    if isinstance(node, exp.Literal) and not node.is_string:
        try:
            value = Decimal(node.this)
        except InvalidOperation:
            return None
        return value if value.is_finite() and (allow_negative or value >= 0) else None
    return None


def _monotone_polarity(node: exp.Expr, where: exp.Where) -> bool | None:
    """Whether ``node`` occurs positively (True) or under an odd number of NOTs (False) in the WHERE clause.

    None if the path to the WHERE clause passes anything but AND, OR, NOT and parentheses (a function argument,
    CASE, a subquery ...): there, loosening the comparison need not loosen the condition.
    """
    positive = True
    parent = node.parent
    while parent is not where:
        if isinstance(parent, exp.Not):
            positive = not positive
        elif not isinstance(parent, exp.And | exp.Or | exp.Paren):
            return None
        parent = parent.parent
    return positive


def normalize_distance_conditions(
    original_query: str, bucket_steps: float | dict[str, float] = 1.0, restrict_to_dist_functions=True
) -> str:
    """
    Normalize the distance conditions of a query to a grid of ``bucket_steps``.

    Every comparison of a distance function with a non-negative number in the outer WHERE clause is loosened to
    the next bucket boundary, so that queries with nearby distances share variants: an upper bound is rounded up,
    a lower bound down (e.g. ``BETWEEN 1.6 AND 3.6`` -> ``BETWEEN 1 AND 4`` with bucket_steps = 1, ``0 - 4`` with
    bucket_steps = 2). The radius of ``ST_DWithin`` / ``ST_DFullyWithin`` is rounded up the same way. Under NOT the
    directions flip, so the condition as a whole is always loosened, also inside OR and NOT BETWEEN. Comparisons in
    other contexts (function arguments, CASE, subqueries) stay unchanged.

    Per-attribute buckets: ``bucket_steps`` as a dict ``{pattern: step}`` buckets every comparison of an expression
    whose SQL text contains the pattern (case-insensitive, first matching pattern wins) with that step, also plain
    columns and negative bounds (``vrate <= -2.5`` -> ``vrate <= -2`` with step 1); ``restrict_to_dist_functions``
    does not apply then.

    Args:
        original_query: The query to be normalized.
        bucket_steps: Bucket width; 0 or negative returns the query unchanged. Or a dict of per-attribute widths.
        restrict_to_dist_functions: Only bucket comparisons of distance functions (default), else of any expression.

    Returns:
        The normalized query.
    """
    if isinstance(bucket_steps, dict):
        per_attr = {str(k).lower(): Decimal(str(v)) for k, v in bucket_steps.items()}
        per_attr = {k: v for k, v in per_attr.items() if v.is_finite() and v > 0}
        if not per_attr:
            return original_query
        allow_negative = True
    else:
        # If bucket_steps is 0 or negative, return original query without distance normalization
        if float(bucket_steps) <= 0:
            return original_query
        steps = Decimal(str(bucket_steps))
        if not steps.is_finite():
            return original_query
        allow_negative = False

    parsed = sqlglot.parse_one(original_query, read=_DIALECT)
    where = parsed.args.get("where") if isinstance(parsed, exp.Select) else None
    if where is None:
        return parsed.sql(dialect=_DIALECT)

    def step_for(side: exp.Expr) -> Decimal | None:
        """Bucket width for comparisons of this expression, None if it is not bucketed."""
        while isinstance(side, exp.Paren):
            side = side.this
        if allow_negative:  # per-attribute steps
            text = side.sql(dialect=_DIALECT).lower()
            return next((v for k, v in per_attr.items() if k in text), None)
        if not restrict_to_dist_functions or (isinstance(side, exp.Func) and is_distance_function(side.sql(dialect=_DIALECT))):
            return steps
        return None

    def literal(node: exp.Expr) -> Decimal | None:
        return _numeric_literal(node, allow_negative)

    for node in list(where.find_all(exp.Between, *_BUCKET_COMPARISONS)):
        if node.find_ancestor(exp.Select) is not parsed:
            continue  # inside a subquery
        positive = _monotone_polarity(node, where)
        if positive is None:
            continue
        if isinstance(node, exp.Between):
            low, high, step = literal(node.args["low"]), literal(node.args["high"]), step_for(node.this)
            if low is None or high is None or step is None:
                continue
            new_low, new_high = _signed_bucket_bound(low, step, up=not positive), _signed_bucket_bound(high, step, up=positive)
            if new_low is not None and new_high is not None:
                node.set("low", new_low)
                node.set("high", new_high)
            continue
        operator = type(node)
        if literal(node.expression) is not None and (step := step_for(node.this)) is not None:
            literal_arg = "expression"
        elif literal(node.this) is not None and (step := step_for(node.expression)) is not None:
            literal_arg, operator = "this", _BUCKET_COMPARISONS[operator]  # 2.5 > DIST(...) is DIST(...) < 2.5
        else:
            continue
        value = literal(node.args[literal_arg])
        assert value is not None
        upper_bound = operator in (exp.LT, exp.LTE)
        bound = _signed_bucket_bound(value, step, up=upper_bound == positive)
        if bound is not None:
            node.set(literal_arg, bound)

    for func in list(where.find_all(exp.Anonymous)):
        if func.name.upper() not in _RADIUS_FUNCTIONS or len(func.expressions) < 3 or func.find_ancestor(exp.Select) is not parsed:
            continue
        positive = _monotone_polarity(func, where)
        radius = _numeric_literal(func.expressions[2])
        step = step_for(func) if allow_negative else steps  # per-attribute: pattern matched against the call's text
        if positive is None or radius is None or step is None:
            continue
        bound = _bucket_bound(radius, step, up=positive)
        if bound is not None:
            func.expressions[2].replace(bound)

    return parsed.sql(dialect=_DIALECT)


def normalize_attribute_conditions(query: str, bucket_steps: dict[str, float]) -> str:
    """Relax numeric comparisons onto per-attribute bucket grids (normalize_distance_conditions with a dict)."""
    return normalize_distance_conditions(query, bucket_steps)


def _add_constraints_to_query(query: str, add_constraints: dict[str, str]) -> str:
    """
    Add constraints to specific tables in a query.

    Each constraint is added once per occurrence of its table in the outer FROM clause, with its columns
    qualified by that occurrence's alias (also references to the table name inside the constraint's
    subqueries), and the WHERE clause is rebuilt in the variant generator's canonical order. Self-joins get
    one unambiguous condition per alias. The result equals the variant of the query with the condition
    written out, so both share cache entries, unless the added condition changes the order in which the
    generator numbers the aliases (t1, t2, ...): the aliases of the given variant are kept.

    Args:
        query: The SQL query to modify
        add_constraints: Dict mapping table names to constraints (e.g. {"points_table": "size = 4"});
            columns may be unqualified or qualified with the table name

    Returns:
        Modified query with constraints added
    """
    if not add_constraints:
        return query

    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)
        select_stmt = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
        if not select_stmt:
            return query

        new_constraints: list[exp.Expr] = []
        for table in select_stmt.find_all(exp.Table):
            if table.parent_select is not select_stmt or table.name not in add_constraints:
                continue
            try:
                # Detached from the helper SELECT, so only columns inside subqueries of the constraint have a SELECT ancestor
                constraint_expr = sqlglot.parse_one(f"SELECT * FROM t WHERE {add_constraints[table.name]}", read=_DIALECT).args["where"].this.copy()
            except Exception as e:
                logger.warning(f"Failed to parse constraint '{add_constraints[table.name]}': {e}")
                continue
            for column in constraint_expr.find_all(exp.Column):
                inner_select = column.find_ancestor(exp.Select)
                if inner_select is None:
                    qualify = column.table in ("", table.name)
                else:
                    # Inside a subquery of the constraint only references to the table name, unless an enclosing subquery
                    # has a FROM entry of that name itself
                    shadowed = False
                    node: exp.Expr | None = inner_select
                    while node is not None:
                        if isinstance(node, exp.Select) and any(
                            source.alias_or_name == table.name for source in node.find_all(exp.Table) if source.parent_select is node
                        ):
                            shadowed = True
                        node = node.parent
                    qualify = column.table == table.name and not shadowed
                if qualify:
                    column.set("table", exp.to_identifier(table.alias_or_name))
            new_constraints.append(constraint_expr)

        if not new_constraints:
            return query

        # Same order as generated variants: conjuncts sorted as text, then simplified
        existing_where = select_stmt.args.get("where")
        conjuncts = list(existing_where.this.flatten()) if existing_where and isinstance(existing_where.this, exp.And) else (
            [existing_where.this] if existing_where else []
        )
        for constraint_expr in new_constraints:
            conjuncts.extend(constraint_expr.flatten() if isinstance(constraint_expr, exp.And) else [constraint_expr])
        # An OR conjunct keeps its parentheses, as in generated variants; joined with AND it would otherwise bind differently
        texts = sorted({(exp.paren(c, copy=False) if isinstance(c, exp.Or) else c).sql(dialect=_DIALECT) for c in conjuncts})
        select_stmt.set("where", exp.Where(this=sqlglot.parse_one(f"SELECT * FROM t WHERE {' AND '.join(texts)}", read=_DIALECT).args["where"].this))
        simplified: exp.Expr = sqlglot.optimizer.simplify.simplify(parsed)
        return simplified.sql(dialect=_DIALECT)
    except Exception as e:
        logger.warning(f"Failed to add constraints to query: {e}")
        return query


def _remove_orphaned_tables(parsed: exp.Expr) -> exp.Expr:
    """Remove tables from FROM that have no remaining WHERE conditions connecting them.

    When a condition (e.g., ST_DWithin) linking a dimension table to the main table is removed,
    the dimension table becomes "orphaned" — it has no remaining conditions connecting it.
    This function detects and removes such orphaned tables and their stale conditions.

    Uses connectivity analysis: builds a graph of aliases connected by shared conditions,
    then removes aliases not reachable from the first (anchor) table.
    Reconstructs SQL from scratch to avoid dangling AST references.
    """
    select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if not select:
        return parsed

    # 1. Get all table aliases from FROM (outer-level only, not subquery tables)
    from_clause = select.find(exp.From)
    if not from_clause:
        return parsed

    table_info: list[tuple[str, exp.Table]] = []  # (lowercase_alias, Table node)
    from_table = from_clause.this
    if isinstance(from_table, exp.Table):
        alias = str(from_table.alias or from_table.name).lower()
        table_info.append((alias, from_table))

    # Comma-joined tables appear as Join nodes in sqlglot
    for join in select.find_all(exp.Join):
        if join.find_ancestor(exp.Subquery):
            continue
        if isinstance(join.this, exp.Table):
            alias = str(join.this.alias or join.this.name).lower()
            table_info.append((alias, join.this))

    alias_set = {a for a, _ in table_info}
    if len(alias_set) <= 1:
        return parsed

    # 2. Get remaining WHERE conditions
    where = select.args.get("where")
    if not where:
        return parsed

    conditions = []
    where_expr = where.this
    if isinstance(where_expr, exp.And):
        conditions = list(where_expr.flatten())
    else:
        conditions = [where_expr]

    # 3. Build connectivity graph
    G = nx.Graph()
    G.add_nodes_from(alias_set)

    for condition in conditions:
        referenced = set()
        for col in condition.find_all(exp.Column):
            if col.table and col.table.lower() in alias_set:
                referenced.add(col.table.lower())
        for exists_node in condition.find_all(exp.Exists):
            for col in exists_node.find_all(exp.Column):
                if col.table and col.table.lower() in alias_set:
                    referenced.add(col.table.lower())

        ref_list = list(referenced)
        for i in range(len(ref_list)):
            for j in range(i + 1, len(ref_list)):
                G.add_edge(ref_list[i], ref_list[j])

    # 4. Connected component from anchor (first table)
    anchor = table_info[0][0]
    connected = set(nx.node_connected_component(G, anchor)) if anchor in G else {anchor}

    # 5. Orphaned aliases
    orphaned = alias_set - connected
    if not orphaned:
        return parsed

    # 6. Reconstruct SQL without orphaned tables (avoids dangling AST commas)
    kept_tables = [(a, t) for a, t in table_info if a not in orphaned]

    new_conditions = []
    for condition in conditions:
        referenced = set()
        for col in condition.find_all(exp.Column):
            if col.table:
                referenced.add(col.table.lower())
        if not referenced or not (referenced & orphaned):
            new_conditions.append(condition)

    select_clause = ", ".join(expr.sql(dialect=_DIALECT) for expr in select.expressions)
    distinct_keyword = "DISTINCT " if select.args.get("distinct") else ""
    from_parts = [t.sql(dialect=_DIALECT) for _, t in kept_tables]
    sql = f"SELECT {distinct_keyword}{select_clause} FROM {', '.join(from_parts)}"
    if new_conditions:
        where_parts = [c.sql(dialect=_DIALECT) for c in new_conditions]
        sql += f" WHERE {' AND '.join(where_parts)}"

    for clause_name in ["group", "order", "limit", "having"]:
        clause = select.args.get(clause_name)
        if clause:
            sql += f" {clause.sql(dialect=_DIALECT)}"

    return sqlglot.parse_one(sql, read=_DIALECT)


def _remove_constraints_from_query(query: str, attributes_to_remove: list[str]) -> str:
    """
    Remove constraints involving specific attributes from a query.

    Args:
        query: The SQL query to modify
        attributes_to_remove: List of attribute names to remove from constraints

    Returns:
        Modified query with specified constraints removed
    """
    if not attributes_to_remove:
        return query

    try:
        parsed = sqlglot.parse_one(query, read=_DIALECT)

        # Function to check if an expression contains any of the attributes to remove
        def contains_attribute(expr, attrs):
            for col in expr.find_all(exp.Column):
                if col.name in attrs:
                    return True
            return False

        # Process WHERE clause
        select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
        if select and select.args.get("where"):
            where = select.args["where"].this

            if isinstance(where, exp.And):
                # Filter out conditions that contain the attributes
                new_conditions = []
                for condition in where.flatten():
                    if not contains_attribute(condition, attributes_to_remove):
                        new_conditions.append(condition)

                if new_conditions:
                    # Rebuild the WHERE clause
                    if len(new_conditions) == 1:
                        select.set("where", exp.Where(this=new_conditions[0]))
                    else:
                        # Combine remaining conditions with AND
                        combined = new_conditions[0]
                        for cond in new_conditions[1:]:
                            combined = exp.And(this=combined, expression=cond)
                        select.set("where", exp.Where(this=combined))
                else:
                    # Remove WHERE clause entirely if no conditions remain
                    select.set("where", None)
            else:
                # Single condition in WHERE
                if contains_attribute(where, attributes_to_remove):
                    select.set("where", None)

        # Remove orphaned tables (tables with no remaining conditions connecting them)
        parsed = _remove_orphaned_tables(parsed)

        return parsed.sql(dialect=_DIALECT)
    except Exception as e:
        logger.warning(f"Failed to remove constraints from query: {e}")
        return query


def _apply_constraint_modifications(
    queries: set[str],
    add_constraints: dict[str, str] | None = None,
    remove_constraints_all: list[str] | None = None,
    remove_constraints_add: list[str] | None = None,
) -> set[str]:
    """
    Apply constraint modifications to a set of queries.

    Args:
        queries: Set of SQL queries to modify
        add_constraints: Constraints to add to specific tables
        remove_constraints_all: Attributes to remove from all queries
        remove_constraints_add: Attributes to remove, creating additional variants

    Returns:
        Set of modified queries
    """
    result_queries = set()

    # First, handle remove_constraints_all (modifies all queries)
    if remove_constraints_all:
        modified_queries = set()
        for q in queries:
            modified_q = _remove_constraints_from_query(q, remove_constraints_all)
            modified_queries.add(modified_q)
        queries = modified_queries

    # Second, handle remove_constraints_add (creates additional variants)
    if remove_constraints_add:
        # Keep original queries and add variants with constraints removed
        result_queries.update(queries)
        for q in queries:
            modified_q = _remove_constraints_from_query(q, remove_constraints_add)
            result_queries.add(modified_q)
    else:
        result_queries = queries.copy()

    # Finally, handle add_constraints (can create multiple variants per query)
    if add_constraints:
        final_queries = set()
        for q in result_queries:
            # For each query, create a variant with constraints added
            modified_q = _add_constraints_to_query(q, add_constraints)
            final_queries.add(modified_q)
            # Also keep the original
            final_queries.add(q)
        result_queries = final_queries

    return result_queries


def _key_source_from_select(parsed: exp.Expr, partition_key: str) -> str | None:
    """The source of the partition key the query's SELECT names, for variants without partition key joins.

    Without key joins, the tables of a query hold different keys, so a variant is a relaxation of the query
    only if it selects the key of the alias the query selects. Every table of the top-level FROM and JOIN
    clauses is a candidate, not only the FROM table: a query selecting a joined table's key would otherwise
    get variants that select the first table's key. The source is the table name when the table occurs once
    (the variants are those of passing the name), and the alias when it occurs more than once: with the name,
    a self-join's variants without the selected alias would be generated, and they hold the other alias's keys.

    Returns:
        The table name or alias, or None when the SELECT names no qualified partition key column.
    """
    select = parsed if isinstance(parsed, exp.Select) else parsed.find(exp.Select)
    if select is None:
        return None
    from_ = select.args.get("from_") or select.args.get("from")
    items = ([from_.this] if from_ is not None else []) + [join.this for join in select.args.get("joins") or []]
    tables = [table for item in items for table in item.find_all(exp.Table)]
    for expression in select.expressions:
        column = expression.find(exp.Column)
        if column is None or column.name != partition_key or not column.table:
            continue
        for table in tables:
            if (table.alias or table.name) == column.table:
                occurrences = sum(1 for other in tables if other.name == table.name)
                return str(column.table) if occurrences > 1 else str(table.name)
    return None


def generate_all_query_hash_pairs(
    query: str,
    partition_key: str,
    min_component_size: int = 1,
    follow_graph: bool = True,
    keep_all_attributes: bool = True,
    canonicalize_queries: bool = False,
    auto_detect_partition_join: bool = True,
    max_component_size: int | None = None,
    partition_join_table: str | None = None,
    warn_no_partition_key: bool = True,
    strip_select: bool = True,
    bucket_steps: float | dict[str, float] | list = 1.0,
    add_constraints: dict[str, str] | None = None,
    remove_constraints_all: list[str] | None = None,
    remove_constraints_add: list[str] | None = None,
    skip_partition_key_joins: bool = False,
    geometry_column: str | None = None,
    partition_key_source_table: str | None = None,
    max_conditions_removed: int | None = None,
    protected_patterns: list[str] | None = None,
    grid_cell_size: float | None = None,
    **kwargs: Any,
) -> list[tuple[str, str]]:
    """
    Generate all query hash pairs for a given query with configurable variant generation.

    Args:
        query: The SQL query to process
        partition_key: The partition key identifier
        min_component_size: Minimum size for query components
        follow_graph: Whether to follow multi-point non-equality joins (e.g. spatial constraints)
        keep_all_attributes: Whether to keep all attributes in variants fixed
        canonicalize_queries: Whether to canonicalize queries for consistent hashing
        auto_detect_partition_join: Automatically detect partition join patterns
        max_component_size: Maximum size for query components
        partition_join_table: Specific table to use as partition join center
        warn_no_partition_key: Whether to warn if partition key is missing
        strip_select: Whether to strip SELECT clause
        bucket_steps: Step size for normalizing distance conditions (e.g., 1.0, 0.5, etc.)
        add_constraints: Dict mapping table names to constraints to add (e.g., {"table": "col = val"})
        remove_constraints_all: List of attribute names to remove from all query variants
        remove_constraints_add: List of attribute names to remove, creating additional variants
        partition_key_source_table: Table name or alias that contains the partition key column.
            When set, only fragment variants that include this table/alias are generated, and the SELECT
            clause references the correct alias. Can be a table name (e.g., "pois") or a specific
            alias (e.g., "p1") for self-join disambiguation. When None and geometry_column is set,
            auto-detected from the first FROM table. When None and skip_partition_key_joins=True,
            auto-detected from the original SELECT clause: the table of the selected key column, or its
            alias when the table occurs more than once. Without key joins, a table name passed for a
            table that occurs more than once also generates the variants of its other aliases, which hold
            other keys; pass the alias unless every lookup widens the cached keys (spatial buffer,
            temporal dilation).
        protected_patterns: If set, conditions containing any of these substrings
            (case-insensitive) are protected from removal during variant generation.
            Only unprotected conditions are candidates for removal. Useful for ensuring
            cheap relational filters are always present in every variant.
        grid_cell_size: For a grid-cell spatial key (``partitioncache.spatial_grid``): requires
            ``geometry_column``. The fragments are the spatial ones, but each pair's SQL selects the
            distinct grid cells of all its geometry columns as the partition key, and the hash is that
            projected SQL's, so entries of different cell sizes never share a hash.

    Returns:
        List of tuples containing (query_text, query_hash) pairs
    """
    # Handle deprecated star_join_* parameter names (only apply if explicit param is at default)
    deprecated = handle_deprecated_kwargs(kwargs, "generate_all_query_hash_pairs")
    if "partition_join_table" in deprecated:
        if partition_join_table is not None:
            raise TypeError("Cannot pass both 'partition_join_table' and deprecated 'star_join_table'")
        partition_join_table = deprecated["partition_join_table"]
    if "auto_detect_partition_join" in deprecated:
        auto_detect_partition_join = deprecated["auto_detect_partition_join"]

    query = normalize_regex_operators(query)

    # Outer joins (LEFT/RIGHT/FULL) at the top-level scope cannot be safely decomposed
    # into cache variants: the comma-join rewrite used during normalization has inner-join
    # semantics and would drop preserved-side rows without a join partner. The resulting
    # cached partition-key set would be a subset of the original query's set, so applying
    # such a cache entry could exclude valid partitions (false negatives). These queries
    # are excluded from variant generation and must be executed unchanged.
    if query_contains_top_level_outer_join(query):
        logger.warning(
            "generate_all_query_hash_pairs: query contains a top-level outer join "
            "(LEFT/RIGHT/FULL JOIN); PartitionCache does not generate cache variants for it "
            "because the inner-join rewrite could exclude valid partitions. Returning no "
            "variants; execute the query unchanged."
        )
        return []

    # Decomposition reads the tables and conditions of the outermost SELECT; a common table expression would be
    # decomposed from its body or lost from the variants
    if _has_with_clause(query):
        logger.warning(
            "generate_all_query_hash_pairs: query has a WITH clause (common table expression); PartitionCache does not "
            "generate cache variants for it. Returning no variants; execute the query unchanged."
        )
        return []

    # The alias handling only recognises identifiers: for an alias such as "1u" or "a$b" its conditions
    # would be lost and the variants would reference aliases that are not in their FROM clause
    if _has_alias_that_needs_quotes(query):
        logger.warning(
            "generate_all_query_hash_pairs: query uses a table alias or name that is not a plain identifier "
            "(letters, digits and underscores, not starting with a digit); PartitionCache does not generate "
            "cache variants for it. Returning no variants; execute the query unchanged."
        )
        return []

    if (unaliased := _unaliased_quoted_table(query)) is not None:
        logger.warning(
            f"generate_all_query_hash_pairs: table {unaliased} has no alias and a name that needs its quotes; the variants "
            "refer to it unquoted. PartitionCache does not generate cache variants for it (give the table an alias). "
            "Returning no variants; execute the query unchanged."
        )
        return []

    if (captured := _subquery_alias_conflict(query)) is not None:
        logger.warning(
            f"generate_all_query_hash_pairs: a subquery defines the table or alias '{captured}', which the renaming of the "
            "outer aliases in the variants would capture; PartitionCache does not generate cache variants for it. "
            "Returning no variants; execute the query unchanged."
        )
        return []

    query_set: set[str] = set()

    # If strip_select=False, extract the original SELECT clause BEFORE clean_query()
    # replaces it with *, so downstream generate_partial_queries can preserve it.
    pre_clean_select_clause: str | None = None
    if not strip_select:
        try:
            _parsed = sqlglot.parse_one(query, read=_DIALECT)
            _sel = _parsed.find(exp.Select) if not isinstance(_parsed, exp.Select) else _parsed
            if _sel and _sel.expressions and not (len(_sel.expressions) == 1 and isinstance(_sel.expressions[0], exp.Star)):
                # Without comments: a comment such as "-- user's name" holds a quote that would read as the
                # start of a string literal and stop alias renaming; comments also do not belong in hashes
                pre_clean_select_clause = ", ".join(e.sql(dialect=_DIALECT, comments=False) for e in _sel.expressions)
        except Exception:
            pre_clean_select_clause = None

    # Auto-detect partition_key_source_table from original SELECT clause
    # Only when not explicitly set and skip_partition_key_joins is active
    # (when skip_partition_key_joins=False, equijoins are generated so t1 is always valid)
    if partition_key_source_table is None and skip_partition_key_joins:
        try:
            partition_key_source_table = _key_source_from_select(sqlglot.parse_one(query, read=_DIALECT), partition_key)
        except Exception:
            pass

    # Clean the query
    query = clean_query(query)

    # Create all possible partial queries
    query_set_diff_combinations = set(
        generate_partial_queries(
            query,
            partition_key,
            min_component_size,
            follow_graph,
            keep_all_attributes,
            other_functions_as_distance_conditions=True,
            auto_detect_partition_join=auto_detect_partition_join,
            max_component_size=max_component_size,
            partition_join_table=partition_join_table,
            warn_no_partition_key=warn_no_partition_key,
            strip_select=strip_select,
            skip_partition_key_joins=skip_partition_key_joins,
            geometry_column=geometry_column,
            pre_clean_select_clause=pre_clean_select_clause,
            partition_key_source_table=partition_key_source_table,
            max_conditions_removed=max_conditions_removed,
            protected_patterns=protected_patterns,
        )
    )
    query_set.update(query_set_diff_combinations)

    # Create bucket variants with normalized distances (Example: 1.6 - 3.6 -> 1 - 4 WITH bucket_steps = 1).
    # A list of bucket_steps yields one bucketed variant set per granularity level (fine to coarse).
    bucket_levels = bucket_steps if isinstance(bucket_steps, list) else [bucket_steps]
    nor_dist_queries = [normalize_distance_conditions(query, bucket_steps=b) for b in bucket_levels]

    generated_from = {query}
    for nor_dist_query in nor_dist_queries:
        if nor_dist_query in generated_from:
            # Bucketing changed nothing (no distance condition to round): the same statement gives the same variants,
            # which for a long statement cost as much as the first generation again
            continue
        generated_from.add(nor_dist_query)
        query_set.update(
            set(
                generate_partial_queries(
                    nor_dist_query,
                    partition_key,
                    min_component_size,
                    follow_graph,
                    keep_all_attributes,
                    other_functions_as_distance_conditions=True,  # TODO evaluate if how performance is affected if is turned off
                    auto_detect_partition_join=auto_detect_partition_join,
                    max_component_size=max_component_size,
                    partition_join_table=partition_join_table,
                    warn_no_partition_key=warn_no_partition_key,
                    strip_select=strip_select,
                    skip_partition_key_joins=skip_partition_key_joins,
                    geometry_column=geometry_column,
                    pre_clean_select_clause=pre_clean_select_clause,
                    partition_key_source_table=partition_key_source_table,
                    max_conditions_removed=max_conditions_removed,
                    protected_patterns=protected_patterns,
                )
            )
        )

    # Apply constraint modifications to all generated queries
    query_set = _apply_constraint_modifications(
        query_set, add_constraints=add_constraints, remove_constraints_all=remove_constraints_all, remove_constraints_add=remove_constraints_add
    )  # TODO This would sometimes require a different ordering as the reassignment of aliases in the variant creation could be different

    # If we have constraint modifications, also apply them to normalized distance variants
    if add_constraints or remove_constraints_add:
        # Generate normalized distance variants for modified queries
        additional_normalized_queries = set()
        for q in query_set:
            if q != query and q not in nor_dist_queries:  # Avoid re-processing original queries
                for b in bucket_levels:
                    nor_q = normalize_distance_conditions(q, bucket_steps=b)
                    if nor_q != q:  # Only add if normalization changed something
                        additional_normalized_queries.add(nor_q)
        query_set.update(additional_normalized_queries)

    if canonicalize_queries:
        # canonicalize each query (to make sure that the hash is unique for the same query)
        # Not needed if the query is already canonicalized (e.g. if the query is always generated by the same functions)
        can_query_set = set()
        for baseq in query_set:  # TODO Performance needs to be improved
            sqlglot_query = sqlglot.parse_one(baseq, read=_DIALECT)
            nquery = sqlglot.optimizer.canonicalize.canonicalize(sqlglot_query)
            q = nquery.sql(dialect=_DIALECT, copy=False)
            can_query_set.add(q)
        pairs = [(q, hash_query(q)) for q in can_query_set]
    else:
        pairs = [(q, hash_query(q)) for q in query_set]
    if grid_cell_size is not None:
        from partitioncache.spatial_grid import cell_projection_sql

        if geometry_column is None:
            raise ValueError("grid_cell_size requires geometry_column")
        projected = (cell_projection_sql(q, geometry_column, grid_cell_size, partition_key) for q, _ in pairs)
        pairs = [(pq, hash_query(pq)) for pq in projected]
    return pairs


def order_variants_for_population(query_hash_pairs: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Order query variants so that smaller variants are populated first.

    ``generate_all_query_hash_pairs`` returns variants in set order, which is arbitrary.
    The relaxations of a variant join fewer tables or keep fewer conditions, so sorting by
    (table count, condition count) means they are usually cached by the time the variant
    itself runs, and cache-aware population can restrict it to their intersected keys.
    The sort is stable; variants that cannot be parsed keep their relative order at the end.

    Args:
        query_hash_pairs: (variant_query, hash) pairs as returned by ``generate_all_query_hash_pairs``.

    Returns:
        The same pairs, smallest variants first.
    """

    def size(pair: tuple[str, str]) -> tuple[float, float]:
        measured = variant_size(pair[0])
        return (float("inf"), float("inf")) if measured is None else measured

    # The hash as last key makes the order reproducible; the input comes in set order
    return sorted(query_hash_pairs, key=lambda pair: (*size(pair), pair[1]))


def variant_size(query: str) -> tuple[int, int] | None:
    """(table count, condition count) of a query variant, or None if it is not a single parsable SELECT.

    Only the outer FROM counts as tables; the tables of IN/EXISTS subqueries belong to their condition.
    The conditions are the conjuncts of the outer WHERE.
    """
    try:
        select = sqlglot.parse_one(query, read=_DIALECT)
    except sqlglot.ParseError:
        return None
    if not isinstance(select, exp.Select):
        return None
    tables = sum(1 for table in select.find_all(exp.Table) if table.parent_select is select)
    where = select.args.get("where")
    if where is None:
        conditions = 0
    elif isinstance(where.this, exp.And):
        conditions = len(list(where.this.flatten()))
    else:
        conditions = 1
    return (tables, conditions)


def variant_key_alias(query: str, partition_key: str, sql_dialect: str = "postgres") -> str | None:
    """The alias of the table whose partition key a query variant selects, or None if it selects no qualified key.

    Variants select ``DISTINCT <alias>.<partition_key>``. Restricting only this table to a superset of the variant's
    keys keeps every row of its result, however its other tables are related to it; restricting the other tables too
    is equivalent only when they are all joined on the partition key.
    """
    try:
        select = sqlglot.parse_one(query, read=sql_dialect)
    except sqlglot.ParseError:
        return None
    if not isinstance(select, exp.Select) or len(select.expressions) != 1:
        return None
    column = select.expressions[0]
    if isinstance(column, exp.Alias):
        column = column.this
    if isinstance(column, exp.Column) and column.name == partition_key and column.table:
        return column.table
    return None


POPULATION_FORMS = ("distinct", "exists")
# The generator names the partition-join table of a variant p1 (p<N> if that alias is taken) and its other tables t<N>
_PARTITION_JOIN_VARIANT_ALIAS_RE = re.compile(r"p\d+")
# The clauses a variant SELECT may have to be put in the EXISTS form; any other clause keeps the variant as it is
_EXISTS_FORM_CLAUSES = frozenset({"expressions", "distinct", "from_", "joins", "where"})


def to_population_form(query: str, partition_key: str, form: str = "distinct", *, key_unique: bool = False, sql_dialect: str = "postgres") -> str:
    """The text a query variant is executed in to populate the cache.

    ``"distinct"`` (the default) returns ``query`` unchanged. ``"exists"`` puts a variant that selects the key of its
    partition-join table into the form

        SELECT DISTINCT p1.<key> FROM <partition-join table> AS p1 WHERE EXISTS (SELECT 1 FROM <other tables> WHERE <conditions>)

    which returns the same keys: a partition-join table row is kept if some combination of the other tables meets
    the conditions, and PostgreSQL can stop at the first one. ``key_unique=True`` also drops the outer DISTINCT,
    for a partition-join table that holds each key once.

    Only the execution text changes: the hash, the cache lookup, the queued text and the stored query text stay those
    of the variant. Returned unchanged: a dialect other than PostgreSQL; a variant without a partition-join table
    (the generator's alias ``p1``) or with no other table; a partition-key subquery condition (``<alias>.<key> IN
    (SELECT ...)`` or ``= ANY (SELECT ...)``); geometry or grid-cell output; and anything but a single ``SELECT
    DISTINCT <alias>.<key>`` over a comma-separated list of tables (explicit joins, GROUP BY, ORDER BY, LIMIT, a WITH
    clause, a set operation, a script).

    Args:
        query: A query variant, as from ``generate_all_query_hash_pairs``.
        partition_key: The partition key column the variant selects.
        form: ``"distinct"`` or ``"exists"``.
        key_unique: ``"exists"`` only: the partition-join table holds each key once, so the outer DISTINCT is dropped.
        sql_dialect: The dialect the variant runs in; only ``"postgres"`` is put in the EXISTS form.

    Raises:
        ValueError: For an unknown form.
    """
    if form not in POPULATION_FORMS:
        raise ValueError(f"Unknown population form {form!r}, expected one of {POPULATION_FORMS}")
    if form == "distinct" or sql_dialect != "postgres":
        return query
    rewritten = _exists_population_form(query, partition_key, key_unique)
    return query if rewritten is None else rewritten


def _exists_population_form(query: str, partition_key: str, key_unique: bool) -> str | None:
    """The EXISTS form of a variant (see ``to_population_form``), or None if it does not qualify."""
    try:
        select = sqlglot.parse_one(query, read=_DIALECT)
    except ParseError:
        return None
    if not isinstance(select, exp.Select) or any(value for key, value in select.args.items() if key not in _EXISTS_FORM_CLAUSES):
        return None
    distinct = select.args.get("distinct")
    if not isinstance(distinct, exp.Distinct) or distinct.args.get("on") is not None or len(select.expressions) != 1:
        return None
    key = select.expressions[0]
    if not isinstance(key, exp.Column) or key.name != partition_key or not _PARTITION_JOIN_VARIANT_ALIAS_RE.fullmatch(key.table):
        return None
    from_ = select.args.get("from_")
    joins = select.args.get("joins") or []
    if from_ is None or any(value for join in joins for name, value in join.args.items() if name != "this"):
        return None  # only comma-separated tables: an explicit join's ON or kind does not move into the EXISTS as is
    tables = [from_.this, *(join.this for join in joins)]
    if not all(isinstance(table, exp.Table) for table in tables):
        return None
    hubs = [table for table in tables if table.alias_or_name == key.table]
    if len(hubs) != 1 or len(tables) < 2:
        return None
    where = select.args.get("where")
    if where is not None and any(_is_partition_key_subquery_condition(conjunct, partition_key) for conjunct in _conjuncts(where.this)):
        return None  # a partition-key subquery stays a filter of the whole statement, as in the DISTINCT form

    others = [table for table in tables if table is not hubs[0]]
    inner = exp.Select(expressions=[exp.Literal.number(1)]).from_(others[0].copy(), copy=False)
    if others[1:]:
        inner.set("joins", [exp.Join(this=table.copy()) for table in others[1:]])
    if where is not None:
        inner.set("where", where.copy())
    outer = exp.Select(expressions=[key.copy()]).from_(hubs[0].copy(), copy=False).where(exp.Exists(this=inner), copy=False)
    if not key_unique:
        outer.set("distinct", exp.Distinct())
    return outer.sql(dialect=_DIALECT)


def _conjuncts(condition: exp.Expr) -> list[exp.Expr]:
    """The top-level AND terms of a condition, without enclosing parentheses."""
    while isinstance(condition, exp.Paren):
        condition = condition.this
    if isinstance(condition, exp.And):
        return _conjuncts(condition.this) + _conjuncts(condition.expression)
    return [condition]


def _is_partition_key_subquery_condition(condition: exp.Expr, partition_key: str) -> bool:
    """Whether a condition is ``<alias>.<key> IN (SELECT ...)`` or ``<alias>.<key> = ANY (SELECT ...)``."""
    if isinstance(condition, exp.In) and condition.args.get("query") is not None:
        column = condition.this
    elif isinstance(condition, exp.EQ) and isinstance(condition.expression, exp.Any) and isinstance(condition.expression.this, exp.Subquery | exp.Select):
        column = condition.this
    else:
        return False
    return isinstance(column, exp.Column) and column.name == partition_key


def hash_query(query: str) -> str:
    return hashlib.sha1(query.encode()).hexdigest()


_RADIUS_DISTANCE_FUNCTIONS = frozenset({"ST_DWITHIN", "ST_DFULLYWITHIN"})


def _constant_number(node: exp.Expr) -> tuple[Decimal, bool] | None:
    """Value of a constant numeric expression and whether it is an integer, or None if it is not constant.

    Literals combined with ``+ - * /`` and parentheses; integer division truncates as in PostgreSQL (``999 / 2`` is 499).
    """
    if isinstance(node, exp.Paren):
        return _constant_number(node.this)
    if isinstance(node, exp.Literal):
        if node.is_string:
            return None
        try:
            value = Decimal(node.this)
        except InvalidOperation:
            return None
        return (value, not any(c in node.this for c in ".eE")) if value.is_finite() else None
    if isinstance(node, exp.Neg):
        inner = _constant_number(node.this)
        return None if inner is None else (-inner[0], inner[1])
    if not isinstance(node, exp.Add | exp.Sub | exp.Mul | exp.Div):
        return None
    left, right = _constant_number(node.this), _constant_number(node.expression)
    if left is None or right is None:
        return None
    is_int = left[1] and right[1]
    if isinstance(node, exp.Add):
        return left[0] + right[0], is_int
    if isinstance(node, exp.Sub):
        return left[0] - right[0], is_int
    if isinstance(node, exp.Mul):
        return left[0] * right[0], is_int
    if right[0] == 0:
        return None
    quotient = left[0] / right[0]
    return (quotient.to_integral_value(rounding="ROUND_DOWN"), True) if is_int else (quotient, False)


def _single_alias(node: exp.Expr) -> str | None:
    """The one table alias every column of ``node`` is qualified with, or None (no column, several, unqualified, subquery)."""
    if node.find(exp.Select) is not None:
        return None
    aliases = {column.table for column in node.find_all(exp.Column)}
    if len(aliases) != 1 or "" in aliases:
        return None
    return aliases.pop()


# PostGIS functions whose value is at least the distance between their first two geometries
_DISTANCE_CALLS = frozenset({"ST_DISTANCE", "ST_DISTANCESPHERE", "ST_DISTANCESPHEROID", "ST_3DDISTANCE", "ST_MAXDISTANCE", "ST_3DMAXDISTANCE"})


def _comparison_sides(node: exp.Expr) -> tuple[exp.Expr, exp.Expr] | None:
    """``(d, r)`` if ``node`` is an upper bound ``d < r``, ``d <= r``, ``r > d``, ``r >= d`` or ``d BETWEEN x AND r``, else None."""
    if isinstance(node, exp.LT | exp.LTE):
        return node.this, node.expression
    if isinstance(node, exp.GT | exp.GTE):
        return node.expression, node.this
    if isinstance(node, exp.Between) and node.args.get("high") is not None:
        return node.this, node.args["high"]
    return None


def _distance_call_aliases(node: exp.Expr) -> tuple[str, str] | None:
    """The two aliases of a PostGIS distance call between two of them (``ST_Distance(a.geom, b.geom)``), else None.

    Other expressions, also those :func:`is_distance_function` accepts (a squared distance, ``SQRT(...)`` of
    coordinates, a user function), are not read as a distance: their value need not be the distance in the unit of
    the geometry column.
    """
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Anonymous):
        name, args = str(node.name).upper(), list(node.expressions)
    elif isinstance(node, exp.Func):
        name, args = node.sql_name().upper(), [arg for arg in node.args.values() if isinstance(arg, exp.Expr)]
    else:
        return None
    if name not in _DISTANCE_CALLS or len(args) < 2:
        return None
    alias1, alias2 = _single_alias(args[0]), _single_alias(args[1])
    if alias1 is None or alias2 is None or alias1 == alias2:
        return None
    a1, a2 = sorted((alias1, alias2))
    return a1, a2


def _distance_predicate(node: exp.Expr) -> tuple[str, str, float | None] | None:
    """``(alias1, alias2, radius)`` if ``node`` holds only for rows of two aliases within ``radius`` of each other.

    Recognised: ``ST_DWithin(a.g, b.g, r)`` and ``ST_DFullyWithin``, and an upper bound on a PostGIS distance call of
    two aliases (``ST_Distance``, ``ST_DistanceSphere``, ...) in either direction: ``d < r``, ``d <= r``, ``r > d``,
    ``r >= d``, ``d BETWEEN x AND r``. The radius is None when it is not a constant expression. Anything else,
    including a lower bound and a bound on another expression of the two aliases, is None.
    """
    while isinstance(node, exp.Paren):
        node = node.this
    if isinstance(node, exp.Anonymous) and str(node.name).upper() in _RADIUS_DISTANCE_FUNCTIONS:
        args = node.expressions
        if len(args) < 3:
            return None
        alias1, alias2 = _single_alias(args[0]), _single_alias(args[1])
        if alias1 is None or alias2 is None or alias1 == alias2:
            return None
        radius = _constant_number(args[2])
        a1, a2 = sorted((alias1, alias2))
        return a1, a2, None if radius is None else max(float(radius[0]), 0.0)
    sides = _comparison_sides(node)
    aliases = None if sides is None else _distance_call_aliases(sides[0])
    if sides is None or aliases is None:
        return None
    radius = _constant_number(sides[1])
    return aliases[0], aliases[1], None if radius is None else max(float(radius[0]), 0.0)


def _is_distance_comparison(node: exp.Expr) -> bool:
    """Whether ``node`` compares a distance-like expression of two aliases (:func:`is_distance_function`) with a bound."""
    sides = _comparison_sides(node)
    if sides is None or sides[0].find(exp.Select) is not None or not is_distance_function(sides[0].sql(dialect=_DIALECT)):
        return False
    aliases = {column.table for column in sides[0].find_all(exp.Column)}
    return len(aliases) == 2 and "" not in aliases


def _top_level_conjuncts(select: exp.Select) -> list[exp.Expr]:
    """The conditions every result row of ``select`` satisfies: the AND-ed terms of its WHERE and of its inner-join ONs.

    A condition under NOT or OR, in a subquery or in the ON of an outer join is not among them.
    """
    conditions = [select.args["where"].this] if select.args.get("where") is not None else []
    for join in select.args.get("joins") or []:
        if join.args.get("on") is not None and not join.side and join.kind not in ("CROSS", "SEMI", "ANTI"):
            conditions.append(join.args["on"])
    conjuncts: list[exp.Expr] = []
    while conditions:
        condition = conditions.pop(0)
        while isinstance(condition, exp.Paren):
            condition = condition.this
        if isinstance(condition, exp.And):
            conditions[:0] = [condition.left, condition.right]
        else:
            conjuncts.append(condition)
    return conjuncts


def _outer_table_aliases(parsed: exp.Expr) -> list[str] | None:
    """Aliases of the outer FROM clause and its joins, or None unless the query is one SELECT over tables only."""
    if not isinstance(parsed, exp.Select) or parsed.find(exp.With) is not None or parsed.args.get("from_") is None:
        return None
    items = [parsed.args["from_"].this] + [join.this for join in parsed.args.get("joins") or []]
    if not all(isinstance(item, exp.Table) for item in items):
        return None
    return [item.alias_or_name for item in items]


def extract_distance_constraints(query: str, sql_dialect: str = "postgres") -> list[tuple[str, str, float]]:
    """Extract ``(alias1, alias2, distance)`` from the distance constraints that bound every result row of the query.

    A constraint counts only as a top-level conjunct of the outer query (its WHERE or the ON of an inner join), not
    under NOT, inside OR or in a subquery, and only with a constant distance (literals and arithmetic). Two kinds:
      1. ``ST_DWithin(a.geom, b.geom, distance)`` (and ``ST_DFullyWithin``)
      2. An upper bound on a PostGIS distance call of two aliases (``ST_Distance``, ``ST_DistanceSphere``,
         ``ST_DistanceSpheroid``, ``ST_3DDistance``, ``ST_MaxDistance``, ``ST_3DMaxDistance``) in either direction,
         e.g. ``ST_Distance(a.g, b.g) < 500``, ``500 > ST_Distance(a.g, b.g)``,
         ``ST_Distance(a.g, b.g) BETWEEN 1.6 AND 3.6`` (upper bound 3.6). A lower bound alone bounds nothing, and
         neither does a bound on another expression: a squared distance (``POWER(dx, 2) + POWER(dy, 2) < 90000``),
         ``SQRT(...)`` of coordinates or a user function need not be the distance in the geometry column's unit.

    Args:
        query: SQL query string to parse.
        sql_dialect: sqlglot dialect the query is written in.

    Returns:
        List of (alias1, alias2, distance) tuples with alias1 < alias2, one per constraint, sorted.
    """
    try:
        parsed = sqlglot.parse_one(query, read=sql_dialect)
    except ParseError:
        return []
    if not isinstance(parsed, exp.Select):
        return []
    results = []
    for conjunct in _top_level_conjuncts(parsed):
        bound = _distance_predicate(conjunct)
        if bound is not None and bound[2] is not None:
            results.append((bound[0], bound[1], bound[2]))
    return sorted(results)  # type: ignore[arg-type]


def has_distance_predicate(query: str, sql_dialect: str = "postgres") -> bool:
    """Whether the query contains a distance predicate anywhere: also under NOT or OR, in a subquery, or with a variable
    or point radius.

    Unlike :func:`extract_distance_constraints` this bounds nothing; it tells a query without any distance predicate
    from one whose distance predicates do not bound its tables.
    """
    try:
        parsed = sqlglot.parse_one(query, read=sql_dialect)
    except ParseError:
        return False
    for node in parsed.find_all(exp.Anonymous, exp.LT, exp.LTE, exp.GT, exp.GTE, exp.Between):
        if isinstance(node, exp.Anonymous) and str(node.name).upper() in _RADIUS_DISTANCE_FUNCTIONS:
            return True
        if _distance_predicate(node) is not None or _is_distance_comparison(node):
            return True
    return False


def _distance_graph(query: str, sql_dialect: str) -> nx.Graph | None:
    """The aliases of the outer FROM clause, linked by the distance constraints between them; None if not analysable.

    Several constraints on one pair all hold; the largest distance is used, as before the constraints were checked
    for being top-level.
    """
    try:
        parsed = sqlglot.parse_one(query, read=sql_dialect)
    except ParseError:
        return None
    aliases = _outer_table_aliases(parsed)
    if not aliases:
        return None
    graph = nx.Graph()
    graph.add_nodes_from(aliases)
    for alias1, alias2, distance in extract_distance_constraints(query, sql_dialect):
        if alias1 not in graph or alias2 not in graph:
            continue
        if graph.has_edge(alias1, alias2):
            distance = max(graph[alias1][alias2]["weight"], distance)
        graph.add_edge(alias1, alias2, weight=distance)
    return graph


def _weighted_diameter(graph: nx.Graph) -> float:
    lengths = dict(nx.all_pairs_dijkstra_path_length(graph, weight="weight"))
    return float(max((length for targets in lengths.values() for length in targets.values()), default=0.0))


def compute_buffer_distance(query: str, sql_dialect: str = "postgres") -> float | None:
    """The largest distance between two rows of the query's tables: a sound buffer for every cached fragment.

    Nodes are the aliases of the outer FROM clause, edges the distance constraints of
    :func:`extract_distance_constraints` (top-level conjuncts with a constant distance). The result is the weighted
    graph diameter, the longest shortest path: for a star it is the sum of the two largest distances through the hub,
    for a chain the sum along the chain.

    Args:
        query: SQL query string to parse.
        sql_dialect: sqlglot dialect the query is written in.

    Returns:
        The diameter in the unit of the distance constraints; 0.0 for a query over one alias. None (unknown) if two
        aliases are not connected by such constraints, e.g. aliases joined only on an attribute, or a distance under
        NOT or OR, or with a radius that is not constant; also None for a query that is not a single SELECT over
        tables (CTE, set operation, derived table).
    """
    graph = _distance_graph(query, sql_dialect)
    if graph is None or not nx.is_connected(graph):
        return None
    return _weighted_diameter(graph)


def distance_bounded_aliases(query: str, anchor: str, sql_dialect: str = "postgres") -> tuple[set[str], float] | None:
    """The aliases connected to ``anchor`` by distance constraints, and the diameter of their distance graph.

    A fragment of the query whose aliases are all among them holds, for every result row, geometries within that
    diameter of the anchor's geometry. Fragments with another alias do not: its distance to the anchor is unbounded.

    Returns:
        ``(aliases, diameter)``, or None if the query is not analysable (see :func:`compute_buffer_distance`) or
        ``anchor`` is not an alias of its outer FROM clause.
    """
    graph = _distance_graph(query, sql_dialect)
    if graph is None or anchor not in graph:
        return None
    component = nx.node_connected_component(graph, anchor)
    return set(component), _weighted_diameter(graph.subgraph(component))

def generate_all_hashes(
    query: str,
    partition_key: str,
    min_component_size=1,
    follow_graph=True,
    fix_attributes=True,
    canonicalize_queries=False,
    auto_detect_partition_join: bool = True,
    max_component_size: int | None = None,
    partition_join_table: str | None = None,
    warn_no_partition_key: bool = True,
    strip_select: bool = True,
    bucket_steps: float | dict[str, float] | list = 1.0,
    add_constraints: dict[str, str] | None = None,
    remove_constraints_all: list[str] | None = None,
    remove_constraints_add: list[str] | None = None,
    skip_partition_key_joins: bool = False,
    geometry_column: str | None = None,
    partition_key_source_table: str | None = None,
    max_conditions_removed: int | None = None,
    protected_patterns: list[str] | None = None,
    grid_cell_size: float | None = None,
    **kwargs: Any,
) -> list[str]:
    """
    Generates all hashes for the given query.
    """
    # Handle deprecated star_join_* parameter names (only apply if explicit param is at default)
    deprecated = handle_deprecated_kwargs(kwargs, "generate_all_hashes")
    if "partition_join_table" in deprecated:
        if partition_join_table is not None:
            raise TypeError("Cannot pass both 'partition_join_table' and deprecated 'star_join_table'")
        partition_join_table = deprecated["partition_join_table"]
    if "auto_detect_partition_join" in deprecated:
        auto_detect_partition_join = deprecated["auto_detect_partition_join"]

    qh_pairs = generate_all_query_hash_pairs(
        query=query,
        partition_key=partition_key,
        min_component_size=min_component_size,
        follow_graph=follow_graph,
        keep_all_attributes=fix_attributes,
        canonicalize_queries=canonicalize_queries,
        auto_detect_partition_join=auto_detect_partition_join,
        max_component_size=max_component_size,
        partition_join_table=partition_join_table,
        warn_no_partition_key=warn_no_partition_key,
        strip_select=strip_select,
        bucket_steps=bucket_steps,
        add_constraints=add_constraints,
        remove_constraints_all=remove_constraints_all,
        remove_constraints_add=remove_constraints_add,
        skip_partition_key_joins=skip_partition_key_joins,
        geometry_column=geometry_column,
        partition_key_source_table=partition_key_source_table,
        max_conditions_removed=max_conditions_removed,
        protected_patterns=protected_patterns,
        grid_cell_size=grid_cell_size,
    )
    return [x[1] for x in qh_pairs]


if __name__ == "__main__":
    print("To use the query processor, please refer to the documentation")
