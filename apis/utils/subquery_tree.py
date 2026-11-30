"""A dialect-agnostic subquery tree for multidialect transpile.

One lightweight parse (:mod:`apis.utils.lite_parser`) locates every subquery and its
verbatim source. Each subquery is a labelled node holding that source (``raw``);
nesting comes from the parse hierarchy; the whole query is the ROOT.

- :func:`reproduce` rebuilds the exact query from the tree (``reproduce(build_tree(q))
  == q``), so nothing is lost going through the tree.
- :func:`transpile_multidialect` walks the tree and transpiles each subquery to e6,
  splicing the results back. How a region becomes e6 is the ``emit`` hook, so the
  converter can plug its own pipeline in without this module importing it.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError
from sqlglot.dialects import e6
from sqlglot.dialects.dialect import Dialect
from sqlglot.tokens import Token, Tokenizer

from apis.utils.lite_parser import lite_parse
from apis.utils.multidialect import MARKER, PLACEHOLDER, _splice
from apis.utils.region_tokens import RegionTokens, NATIVE_TOKEN_REUSE

logger = logging.getLogger(__name__)


# Spark functions unknown to Postgres whose second argument is a date format
_DATE_FORMAT_FUNCS = {"DATE_FORMAT", "FROM_UNIXTIME", "TO_UNIX_TIMESTAMP", "UNIX_TIMESTAMP"}


class _BackslashTokenizer(Tokenizer):
    # Discovery only needs the structure: a backslash-escaped quote ('it\'s', Tableau
    # E'it\'s') must not end a string early
    STRING_ESCAPES = ["'", "\\"]


@dataclass
class SQNode:
    """A subquery: ``label`` (``"ROOT"`` / ``"S0"`` / ...), verbatim ``raw`` source,
    and ``children`` (directly-nested subqueries, left to right)."""

    label: str
    raw: str
    children: list["SQNode"] = field(default_factory=list)
    start: int = 0
    end: int = 0


def build_tree(query: str, tokens=None) -> SQNode:
    """Build the labelled subquery tree. Each subquery's parent is the nearest
    enclosing subquery, else ROOT."""
    _t = time.perf_counter()
    ast = lite_parse(query, tokens=tokens)
    root = SQNode(label="ROOT", raw=query, end=len(query))

    nodes: dict[int, SQNode] = {}
    for sq in ast.find_all(exp.Subquery):
        if sq.meta.get("raw_sql"):
            nodes[id(sq)] = SQNode(
                label=f"S{len(nodes)}",
                raw=sq.meta["raw_sql"],
                start=sq.meta["raw_start"],
                end=sq.meta["raw_end"],
            )

    for sq in ast.find_all(exp.Subquery):
        node = nodes.get(id(sq))
        if node is None:
            continue
        anc = sq.find_ancestor(exp.Subquery)
        while anc is not None and id(anc) not in nodes:
            anc = anc.find_ancestor(exp.Subquery)
        (nodes[id(anc)] if anc is not None else root).children.append(node)

    logger.info(
        "[TRANSPILE-TIMING] build_tree=%.1f ms (%d subquery node(s))",
        (time.perf_counter() - _t) * 1000,
        len(nodes),
    )
    return root


def _mask(node: SQNode) -> tuple[str, dict[str, SQNode]]:
    """``node.raw`` with each direct child swapped for a ``(SELECT NULL AS marker)``
    placeholder. Returns the masked body and the ``marker -> child`` map."""
    body = node.raw
    children: dict[str, SQNode] = {}
    for k, child in enumerate(node.children):
        marker = MARKER.format(k)
        body = body.replace(child.raw, PLACEHOLDER.format(marker), 1)
        children[marker] = child
    return body, children


def reproduce(node: SQNode) -> str:
    """Rebuild the exact source of ``node`` from the tree (round-trip proof)."""
    body, children = _mask(node)
    for marker, child in children.items():
        body = _splice(body, marker, reproduce(child))
    return body


def parse_region(
    region: str, tokens=None, inner_dialect: str = "databricks"
) -> tuple[str, exp.Expression]:
    """A region is Postgres unless it fails to parse as Postgres or holds a Databricks "..." date
    format, then ``inner_dialect``.
    Returns ``(dialect, tree)`` so the deciding parse is the one that gets transpiled
    (the region is never parsed twice)."""
    _t = time.perf_counter()
    try:
        if tokens is None:
            tree = sqlglot.parse_one(region, read="postgres")
        else:
            trees = Dialect.get_or_raise("postgres").parser().parse(tokens, region)
            parsed = trees[0] if trees else None
            if parsed is None:
                raise ParseError(f"No expression was parsed from '{region}'")
            tree = parsed
        # Spark's fn(x, "yyyy-MM-dd") is valid Postgres too, but there "..." is a string. Spark
        # doesn't quote names with "...", so a quoted alias, table or t."x" keeps it Postgres
        # (and ends the walk: BI queries quote a name right away).
        if inner_dialect == "databricks" and '"' in region and not e6.HYBRID_MULTIDIALECT:
            is_format = False
            for column in (i.parent for i in tree.find_all(exp.Identifier) if i.quoted):
                if not isinstance(column, exp.Column) or column.table:
                    break
                function = column.parent
                is_format |= (
                    isinstance(function, exp.Anonymous)
                    and function.name.upper() in _DATE_FORMAT_FUNCS
                    and column.index == 1
                )
            else:
                if is_format:
                    raise ParseError("Databricks date format string")
        dialect = "postgres"
    except (ParseError, TokenError):
        dialect, tree = (
            inner_dialect,
            sqlglot.parse_one(region, read=inner_dialect, error_level=None),
        )
    logger.info(
        "[TRANSPILE-TIMING] parse_region=%.1f ms -> %s (%d chars)",
        (time.perf_counter() - _t) * 1000,
        dialect,
        len(region),
    )
    return dialect, tree


def _default_emit(region: str, pretty: bool, tokens=None) -> str:
    """Bare region -> e6 (used when no ``emit`` is given)."""
    dialect, tree = parse_region(region, tokens=tokens)
    return tree.sql(dialect="e6", from_dialect=dialect, pretty=pretty, copy=False)


def transpile_multidialect(query: str, pretty: bool = True, emit=None, emit_tokens=None) -> str:
    """Walk the tree; transpile each subquery via ``emit(region, pretty)`` and splice
    children back. ``emit_tokens(region, pretty, tokens)`` opts into token reuse;
    ``tokens`` is None when the region needs normal dialect tokenization. Existing
    two-argument emit hooks remain supported. The default emitter reuses tokens.
    """
    if emit is None and emit_tokens is None:
        emit_tokens = _default_emit
    _t_total = time.perf_counter()
    tokens = _BackslashTokenizer().tokenize(query)
    logger.info(
        "[TRANSPILE-TIMING] discovery tokenize=%.1f ms (%d tokens)",
        (time.perf_counter() - _t_total) * 1000,
        len(tokens),
    )
    root = build_tree(query, tokens=tokens)
    # New native builds can relocate request-owned tokens in bulk. Older wheels
    # retain normal retokenization rather than copying tokens into Python objects.
    retained = (
        RegionTokens(query, tokens)
        if emit_tokens is not None
        and (not tokens or isinstance(tokens[0], Token) or NATIVE_TOKEN_REUSE)
        else None
    )

    def walk(node: SQNode) -> str:
        body, children = _mask(node)
        _t = time.perf_counter()
        if emit_tokens is not None:
            e6 = emit_tokens(body, pretty, retained.mask(node, body) if retained else None)
        else:
            e6 = emit(body, pretty)
        logger.info(
            "[TRANSPILE-TIMING] region %s: emit=%.1f ms (%d chars, %d child(ren))",
            node.label,
            (time.perf_counter() - _t) * 1000,
            len(body),
            len(children),
        )
        for marker, child in children.items():
            child_e6 = walk(child)
            _t = time.perf_counter()
            e6 = _splice(e6, marker, child_e6)
            logger.info(
                "[TRANSPILE-TIMING] region %s: splice %s=%.1f ms",
                node.label,
                child.label,
                (time.perf_counter() - _t) * 1000,
            )
        return e6

    out = walk(root)
    logger.info(
        "[TRANSPILE-TIMING] subquery_tree TOTAL=%.1f ms (%d chars)",
        (time.perf_counter() - _t_total) * 1000,
        len(query),
    )
    return out
