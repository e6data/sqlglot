from __future__ import annotations

import os
from copy import deepcopy
from collections import defaultdict

import typing as t

from sqlglot import exp, transforms, jsonpath
from sqlglot.dialects.dialect import (
    date_delta_sql,
    build_date_delta,
    timestamptrunc_sql,
    build_formatted_time,
    groupconcat_sql,
    rename_func,
    trim_sql,
)
from sqlglot.dialects.spark import Spark
from sqlglot.errors import ParseError
from sqlglot.tokens import TokenType
from sqlglot.helper import seq_get
from sqlglot.optimizer.annotate_types import TypeAnnotator

# Reading ANSI double-quoted identifiers on the Databricks parse path (a source cluster
# with ``spark.sql.doubleQuotedIdentifiers=true``) has two independent opt-in flags:
#
#   * DBR_DOUBLE_QUOTED_IDENTIFIERS (this flag) -- the SAFE, tree-level path. Turns on
#     ``STRING_ALIASES`` so a ``"..."`` in an alias slot (``expr "Date"``) parses as a
#     quoted identifier instead of a string. It also reads the lone argument of AVG,
#     MAX, MIN and SUM as a column (``MAX("x")``). Any other ``"..."`` where a string
#     literal is legal is left alone, so genuine strings are preserved. Qualifier chains such as
#     ``"a"."b"`` are already emitted as identifiers by the e6 generator (unflagged).
#
#   * PRESERVE_DOUBLE_QUOTES_AROUND_IDENTIFIERS_DBR (see the Tokenizer) -- the aggressive
#     lexer path: treats EVERY ``"..."`` as an identifier, so bare references work too,
#     but it cannot tell an identifier from a double-quoted string (false positives).
DBR_DOUBLE_QUOTED_IDENTIFIERS = (
    os.getenv("DBR_DOUBLE_QUOTED_IDENTIFIERS", "false").lower() == "true"
)


class GetJsonObject(exp.JSONExtract):
    """GET_JSON_OBJECT(expr, path) as written in Databricks.

    Generated as a plain JSONExtract (see Generator.getjsonobject_sql), so every dialect keeps
    its output; a dialect that supports GET_JSON_OBJECT maps this class in its TRANSFORMS.
    Defined here rather than in expressions.py so no other dialect parses into it.
    """


class Explain(exp.Command):
    """EXPLAIN [EXTENDED|CODEGEN|COST|FORMATTED] <statement> as written in Databricks.

    A Command that also holds the parsed statement, so the statement is part of the AST and a
    dialect that supports EXPLAIN maps this class in its TRANSFORMS; every other dialect writes it
    back verbatim like any Command. Defined here so no other dialect parses into it.
    """

    arg_types = {"this": True, "expression": False, "statement": False}


Explain.key = exp.Command.key


def _build_json_extract(args: t.List) -> exp.JSONExtract:
    # Transform GET_JSON_OBJECT(expr, '$.<path>') -> expr:<path>
    this = args[0]
    path = args[1].name.lstrip("$.")
    return GetJsonObject(this=this, expression=path)


def _jsonextract_sql(
    self: Databricks.Generator, expression: exp.JSONExtract | exp.JSONExtractScalar
) -> str:
    this = self.sql(expression, "this")
    expr = self.sql(expression, "expression")
    return f"{this}:{expr}"


class DatabricksMakeInterval(exp.MakeInterval):
    # Databricks order: years, months, weeks, days, hours, mins, secs
    arg_types = {
        "year": False,
        "month": False,
        "week": False,
        "day": False,
        "hour": False,
        "minute": False,
        "second": False,
    }


def _build_make_interval(args: t.List) -> DatabricksMakeInterval:
    return DatabricksMakeInterval(
        year=seq_get(args, 0),
        month=seq_get(args, 1),
        week=seq_get(args, 2),
        day=seq_get(args, 3),
        hour=seq_get(args, 4),
        minute=seq_get(args, 5),
        second=seq_get(args, 6),
    )


def build_trim(args: t.List, is_left: bool = True):
    if len(args) < 2:
        return exp.Trim(
            this=seq_get(args, 0),
            position="LEADING" if is_left else "TRAILING",
        )

    else:
        return exp.Trim(
            this=seq_get(args, 1),
            expression=seq_get(args, 0),
            position="LEADING" if is_left else "TRAILING",
        )


def _trim_sql(self: Databricks.Generator, expression: exp.Trim) -> str:
    target = self.sql(expression, "this")
    trim_type = self.sql(expression, "position")
    remove_chars = self.sql(expression, "expression")

    if trim_type.upper() == "LEADING":
        if remove_chars:
            return self.func("LTRIM", remove_chars, target)
        else:
            return self.func("LTRIM", target)
    elif trim_type.upper() == "TRAILING":
        if remove_chars:
            return self.func("RTRIM", remove_chars, target)
        else:
            return self.func("RTRIM", target)

    else:
        return trim_sql(self, expression)


# Databricks-only functions sqlglot has no dedicated node for. Defined here (not in
# expressions.py) on purpose: a Func subclass in expressions.py auto-registers in every
# dialect's parser, which would make Postgres parse these too and stop them from surfacing
# as exp.Anonymous -- the tell the hybrid multidialect path uses to reparse a subquery as
# Databricks (see e6.subquery_sql). Keeping them out of the global registry preserves the
# Postgres-Anonymous behaviour while the Databricks parser (below) builds the typed node, so
# the reparse both fires and stops rejecting these as "unknown to both dialects". Generation
# is a plain pass-through via the default function fallback (name derived from the class).
class ArrayDistinct(exp.Func):
    pass


class Stack(exp.Func):
    arg_types = {"this": True, "expressions": False}
    is_var_len_args = True


class FormatString(exp.Func):
    arg_types = {"this": True, "expressions": False}
    is_var_len_args = True


# Databricks DATE_DIFF is unit-first: date_diff(unit, start, end) (docs). The unit is one of these.
DATE_DIFF_UNITS = {
    "MICROSECOND",
    "MILLISECOND",
    "SECOND",
    "MINUTE",
    "HOUR",
    "DAY",
    "WEEK",
    "MONTH",
    "QUARTER",
    "YEAR",
}


def _build_date_diff(args: t.List) -> exp.DateDiff:
    # Databricks documents DATE_DIFF as date_diff(unit, start, end). Some client SQL emits the
    # unit LAST instead -- date_diff(start, end, unit) -- and the standard unit-first builder
    # then reads the first argument (a date column) as the unit and renders it as a quoted
    # string (e.g. published_date -> 'PUBLISHED_DATE'). When the first argument is not a unit but
    # the last one is, normalize the AST to the documented order by moving the unit to the front
    # (start and end keep their relative positions).
    if (
        len(args) == 3
        and args[0].name.upper() not in DATE_DIFF_UNITS
        and args[2].name.upper() in DATE_DIFF_UNITS
    ):
        args = [args[2], args[0], args[1]]
    return build_date_delta(exp.DateDiff)(args)


class Databricks(Spark):
    SAFE_DIVISION = False
    COPY_PARAMS_ARE_CSV = False
    PRESERVE_ORIGINAL_NAMES = True

    COERCES_TO = defaultdict(set, deepcopy(TypeAnnotator.COERCES_TO))
    for text_type in exp.DataType.TEXT_TYPES:
        COERCES_TO[text_type] |= {
            *exp.DataType.NUMERIC_TYPES,
            *exp.DataType.TEMPORAL_TYPES,
            exp.DataType.Type.BINARY,
            exp.DataType.Type.BOOLEAN,
            exp.DataType.Type.INTERVAL,
        }

    class JSONPathTokenizer(jsonpath.JSONPathTokenizer):
        IDENTIFIERS = ["`", '"']

    class Tokenizer(Spark.Tokenizer):
        IDENTIFIERS = (
            ["`", '"']
            if os.getenv("PRESERVE_DOUBLE_QUOTES_AROUND_IDENTIFIERS_DBR", "false").lower() == "true"
            else ["`"]
        )
        # Databricks default string-literal semantics: a backslash before an otherwise-
        # unrecognized character drops the backslash (`\<other>` -> `<other>`, e.g.
        # `'\"'` -> `"`), per the STRING type docs. Without this sqlglot keeps the backslash
        # (legacy spark.sql.parser.escapedStringLiterals=true) and the E6 generator then
        # re-escapes it to `\\`, doubling it. (Python tokenizer only; the Rust tokenizer
        # does not honor this yet.)
        STRING_ESCAPE_SKIP_UNKNOWN = True
        # (SAMSUNG_TABLEAU_DASHBOARD, SUBQUERY_TREE or SUBQUERY_TREE_MULTIDIALECT) +
        # STRIP_E_STRING_PREFIX: Tableau's Postgres connector binds a parameter holding a control
        # char, quote or backslash as a Postgres escape string E'...'. Read it as a plain string;
        # Databricks strings decode the same backslash escapes.
        if (
            any(
                os.getenv(flag, "false").lower() == "true"
                for flag in (
                    "SAMSUNG_TABLEAU_DASHBOARD",
                    "SUBQUERY_TREE",
                    "SUBQUERY_TREE_MULTIDIALECT",
                )
            )
            and os.getenv("STRIP_E_STRING_PREFIX", "false").lower() == "true"
        ):
            QUOTES = Spark.Tokenizer.QUOTES + [("E'", "'"), ("e'", "'")]
        KEYWORDS = {
            **Spark.Tokenizer.KEYWORDS,
            "VOID": TokenType.VOID,
        }

    class Parser(Spark.Parser):
        LOG_DEFAULTS_TO_LN = True
        STRICT_CAST = True
        COLON_IS_VARIANT_EXTRACT = True
        VALUES_FOLLOWED_BY_PAREN = True

        # Opt-in (DBR_DOUBLE_QUOTED_IDENTIFIERS): let a ``"..."`` in an alias slot
        # (``expr "Date"``, ``AS "Month"``) parse as a quoted identifier rather than a
        # string literal. Only the alias position is affected, so genuine ``"..."``
        # string literals elsewhere are left untouched.
        STRING_ALIASES = DBR_DOUBLE_QUOTED_IDENTIFIERS

        def _parse_command(self) -> exp.Command:
            command = super()._parse_command()
            sql = command.text("expression")
            if command.this != "EXPLAIN" or not sql.strip():
                return command

            # The tokenizer swallows everything after EXPLAIN into one string; parse it so the
            # statement is part of the AST (see Explain)
            style, *rest = sql.split(None, 1)
            if style.upper() in ("EXTENDED", "CODEGEN", "COST", "FORMATTED") and rest:
                sql = rest[0]
            try:
                return Explain(**command.args, statement=self.dialect.parse(sql)[0])
            except ParseError:
                return command

        FUNCTIONS = {
            **Spark.Parser.FUNCTIONS,
            "ARRAY_DISTINCT": ArrayDistinct.from_arg_list,
            "FORMAT_STRING": FormatString.from_arg_list,
            "STACK": Stack.from_arg_list,
            "MAKE_INTERVAL": _build_make_interval,
            # default_unit=None preserves the 2-arg vs 3-arg distinction:
            # 2-arg DATE_ADD(date, n) -> unit=None (returns DATE in DBR);
            # 3-arg DATE_ADD(unit, n, ts) -> unit=Var(unit) (returns TIMESTAMP).
            "DATEADD": build_date_delta(exp.DateAdd, default_unit=None),
            "DATE_ADD": build_date_delta(exp.DateAdd, default_unit=None),
            "DATEDIFF": _build_date_diff,
            "DATE_DIFF": _build_date_diff,
            "FIND_IN_SET": exp.FindInSet.from_arg_list,
            "NEXT_DAY": exp.NextDay.from_arg_list,
            "GETDATE": exp.CurrentTimestamp.from_arg_list,
            "GET_JSON_OBJECT": _build_json_extract,
            "TO_DATE": build_formatted_time(exp.TsOrDsToDate, "databricks"),
            "LTRIM": lambda args: build_trim(args),
            "REGEXP_SUBSTR": exp.RegexpExtract.from_arg_list,
            "RTRIM": lambda args: build_trim(args, is_left=False),
            "SPLIT_PART": exp.SplitPart.from_arg_list,
            "TIMEDIFF": build_date_delta(exp.TimestampDiff),
            "TIMESTAMP_MILLIS": lambda args: exp.UnixToTime(
                this=seq_get(args, 0), scale=exp.UnixToTime.MILLIS
            ),
            "TIMESTAMP_MICROS": lambda args: exp.UnixToTime(
                this=seq_get(args, 0), scale=exp.UnixToTime.MICROS
            ),
            "TIMESTAMP_SECONDS": lambda args: exp.UnixToTime(
                this=seq_get(args, 0), scale=exp.Literal.string("seconds")
            ),
            "TRY_DIVIDE": lambda args: exp.SafeDivide(
                this=seq_get(args, 0), expression=seq_get(args, 1)
            ),
        }

        FACTOR = {
            **Spark.Parser.FACTOR,
            TokenType.MOD: exp.Mod,
        }

        def _parse_lambda(self, alias: bool = False) -> t.Optional[exp.Expression]:
            # DBR_DOUBLE_QUOTED_IDENTIFIERS: the max of a constant string is meaningless, so the
            # lone "..." argument of an (unqualified) aggregate is a column: MAX("x").
            cur = self._curr
            if (
                DBR_DOUBLE_QUOTED_IDENTIFIERS
                and cur
                and self.sql[cur.start : cur.start + 1] == '"'
                and self._prev
                and self._prev.token_type == TokenType.L_PAREN
                and self._next
                and self._next.token_type == TokenType.R_PAREN
                and self._tokens[self._index - 2].text.upper() in ("AVG", "MAX", "MIN", "SUM")
                and (self._index < 3 or self._tokens[self._index - 3].token_type != TokenType.DOT)
            ):
                self._advance()
                this = exp.to_identifier(cur.text, quoted=True)
                return self.expression(exp.Column, this=this)
            return super()._parse_lambda(alias)

        def _parse_primary(self) -> t.Optional[exp.Expression]:
            """
            Override of the base parser's _parse_primary to handle consecutive
            single-quoted string tokens when FIX_QUOTE_ESCAPES is enabled.

            Problem:
                In Databricks SQL, '' inside a string (e.g. 'ROCKIN'' AROUND')
                is not treated as an escape sequence by the tokenizer (Hive-inherited
                STRING_ESCAPES only has '\\'). So the tokenizer splits it into two
                adjacent STRING tokens: 'ROCKIN' and ' AROUND'.

                The base parser (parser.py:5807-5813) sees these adjacent STRING
                tokens and wraps them in an exp.Concat node. The e6 generator then
                outputs this as CONCAT('ROCKIN', ' AROUND'), which is incorrect.

            Solution (gated behind FIX_QUOTE_ESCAPES env var):
                Instead of creating a Concat, we merge consecutive single-quoted
                STRING tokens back into a single exp.Literal, joining the parts
                with '' (two single quotes). This preserves the original quote
                structure as-is in the literal text:

                Input:  'ROCKIN'' AROUND'   (2 adjacent STRING tokens)
                Merged: Literal("ROCKIN'' AROUND") (1 literal, '' preserved)
                Output: 'ROCKIN'' AROUND'   (passed through unchanged)

                Input:  'Côte d''''Azur'    (3 adjacent STRING tokens)
                Merged: Literal("Côte d''''Azur")  (1 literal, '''' preserved)
                Output: 'Côte d''''Azur'    (passed through unchanged)

            Note:
                When FIX_QUOTE_ESCAPES is not enabled, falls back to base behavior
                (adjacent strings become Concat). The rest of _parse_primary
                (DOT+NUMBER, ODBC datetime, _parse_paren) is unchanged from base.
            """
            # ANSI qualifier slot (opt-in via DBR_DOUBLE_QUOTED_IDENTIFIERS): a
            # double-quoted token adjacent to a ``.`` -- ``"x".col`` or ``t."x"`` -- is a
            # qualifier, where a string literal is grammatically impossible, so build it
            # as a quoted identifier. ``self.sql[start] == '"'`` distinguishes a
            # double-quoted token from a single-quoted one after the tokenizer erased the
            # quotes. Any other ``"..."`` is left untouched (except an aggregate's argument,
            # see _parse_lambda), so a genuine string literal is never misread as a column.
            cur = self._curr
            if (
                DBR_DOUBLE_QUOTED_IDENTIFIERS
                and cur is not None
                and cur.token_type == TokenType.STRING
                and cur.start < len(self.sql)
                and self.sql[cur.start] == '"'
            ):
                next_type = self._next.token_type if self._next else None
                prev_type = self._prev.token_type if self._prev else None
                if TokenType.DOT in (next_type, prev_type):
                    self._advance()
                    return exp.to_identifier(cur.text, quoted=True)

            if os.getenv("FIX_QUOTE_ESCAPES", "False").lower() != "true":
                return super()._parse_primary()

            # Branch 1: Match against PRIMARY_PARSERS (handles STRING, NUMBER, etc.)
            if self._match_set(self.PRIMARY_PARSERS):
                token_type = self._prev.token_type
                primary = self.PRIMARY_PARSERS[token_type](self, self._prev)

                # Handle consecutive single-quoted STRING tokens:
                # Merge them into one Literal with '' as separator instead of Concat
                if token_type == TokenType.STRING:
                    parts = [primary]
                    while self._match(TokenType.STRING):
                        parts.append(exp.Literal.string(self._prev.text))

                    if len(parts) > 1:
                        # Join with '' (two single quotes) to preserve the original
                        # quote escaping as-is. The e6 generator's literal_sql is
                        # overridden to output the text without re-escaping, so
                        # '' passes through unchanged to the output.
                        merged = "''".join(e.this for e in parts)
                        return exp.Literal.string(merged)

                return primary

            # Branch 2: Handle .5 style decimal literals (DOT followed by NUMBER)
            if self._match_pair(TokenType.DOT, TokenType.NUMBER):
                return exp.Literal.number(f"0.{self._prev.text}")

            # Branch 3: Check for ODBC datetime literals {d '...'}, {t '...'}, {ts '...'}
            # Must match exact pattern: L_BRACE, VAR (d/t/ts), STRING, R_BRACE
            if (
                self._match(TokenType.L_BRACE, advance=False)
                and self._next
                and self._next.token_type == TokenType.VAR
                and self._next.text.lower() in self.ODBC_DATETIME_LITERALS
                and len(self._tokens) > self._index + 2
                and self._tokens[self._index + 2].token_type == TokenType.STRING
            ):
                self._advance()  # consume L_BRACE
                return self._parse_odbc_datetime_literal()

            # Branch 4: Fallback to parsing parenthesized expressions
            return self._parse_paren()

        def _parse_pivot_aggregation(self) -> t.Optional[exp.Expression]:
            """
            Override to support arbitrary expressions in PIVOT aggregation lists.

            Databricks allows expressions like:
                try_divide(sum(dus), SUM(dus_total)) * 100 AS dus_perc

            Why _parse_bitwise() and not _parse_disjunction():
                The PIVOT syntax is: PIVOT(agg_expr [AS alias], ... FOR col IN (...))
                _parse_disjunction -> _parse_range which includes FOR and IN in its
                RANGE_PARSERS. That means _parse_disjunction would consume
                "expr FOR col IN (...)" as a single comprehension expression,
                stealing the FOR/IN tokens from the PIVOT clause.

                _parse_bitwise stops before _parse_range, so it handles:
                - Function calls: SUM(x), try_divide(a, b)
                - Arithmetic: * 100, + 1, / 2
                - Bitwise ops: &, |, ^
                But does NOT consume FOR or IN, leaving them for _parse_pivot.
            """
            return self._parse_alias(self._parse_bitwise())

        def _parse_where(self, skip_where_token: bool = False) -> t.Optional[exp.Where]:
            """
            Override to handle empty WHERE clauses in Databricks SQL.

            Problem: Queries like "SELECT * FROM table WHERE" (with no condition after WHERE)
            cause a ParseError in the base parser because the Where expression requires a
            'this' (condition) argument.

            Solution: After consuming the WHERE token, we check if there's actually a condition.
            If not, we return None which tells the parent (_parse_query_modifiers) to skip
            attaching a WHERE clause — effectively removing the empty WHERE from the AST.

            Flow:
            1. _match(TokenType.WHERE) checks if current token is WHERE.
               - If yes: consumes it (advances past it), returns True.
               - If no: returns False, and we return None (no WHERE clause present).
            2. _parse_assignment() tries to parse the condition expression after WHERE.
               - e.g. "col = 5" -> returns an EQ expression node
               - e.g. nothing/empty -> returns None
            3. If the parsed condition is None (empty WHERE), return None to drop it.
            4. Otherwise, build the Where expression node as normal.
            """
            # Step 1: Check if the current token is WHERE and consume it
            # skip_where_token=True means the caller already consumed the WHERE token
            # (e.g. _parse_delete, _parse_update) so we skip the token match and go
            # straight to parsing the condition. When False (default), we need to
            # find and consume the WHERE token ourselves.
            if not skip_where_token and not self._match(TokenType.WHERE):
                return None

            # Step 2: Try to parse the condition expression after WHERE
            this = self._parse_assignment()

            # Step 3: If no condition was found, the WHERE clause is empty — drop it
            if not this:
                return None

            # Step 4: Build and return the Where expression node with the parsed condition
            return self.expression(exp.Where, comments=self._prev_comments, this=this)

        def _parse_colon_as_variant_extract(
            self, this: t.Optional[exp.Expression]
        ) -> t.Optional[exp.Expression]:
            """Override for Databricks colon syntax - variant_extract flag is set by parent"""
            result = super()._parse_colon_as_variant_extract(this)
            return result

    class Generator(Spark.Generator):
        TABLESAMPLE_SEED_KEYWORD = "REPEATABLE"
        COPY_PARAMS_ARE_WRAPPED = False
        COPY_PARAMS_EQ_REQUIRED = True
        JSON_PATH_SINGLE_QUOTE_ESCAPE = False
        QUOTE_JSON_PATH = False
        PARSE_JSON_NAME = "PARSE_JSON"

        TRANSFORMS = {
            **Spark.Generator.TRANSFORMS,
            exp.DateAdd: date_delta_sql("DATEADD"),
            exp.DateDiff: date_delta_sql("DATEDIFF"),
            exp.DatetimeAdd: lambda self, e: self.func(
                "TIMESTAMPADD", e.unit, e.expression, e.this
            ),
            exp.DatetimeSub: lambda self, e: self.func(
                "TIMESTAMPADD",
                e.unit,
                exp.Mul(this=e.expression, expression=exp.Literal.number(-1)),
                e.this,
            ),
            exp.DatetimeTrunc: timestamptrunc_sql(),
            exp.Floor: lambda self, e: self.floor_sql(e),
            exp.GroupConcat: groupconcat_sql,
            exp.Select: transforms.preprocess(
                [
                    transforms.eliminate_distinct_on,
                    transforms.unnest_to_explode,
                    transforms.any_to_exists,
                ]
            ),
            exp.JSONExtract: _jsonextract_sql,
            exp.JSONExtractScalar: _jsonextract_sql,
            exp.JSONPathRoot: lambda *_: "",
            exp.ToChar: lambda self, e: self.function_fallback_sql(e),
            exp.SplitPart: rename_func("SPLIT_PART"),
            exp.Trim: _trim_sql,
        }

        TRANSFORMS.pop(exp.TryCast)

        TYPE_MAPPING = {
            **Spark.Generator.TYPE_MAPPING,
            exp.DataType.Type.NULL: "VOID",
        }

        def columndef_sql(self, expression: exp.ColumnDef, sep: str = " ") -> str:
            constraint = expression.find(exp.GeneratedAsIdentityColumnConstraint)
            kind = expression.kind
            if (
                constraint
                and isinstance(kind, exp.DataType)
                and kind.this in exp.DataType.INTEGER_TYPES
            ):
                # only BIGINT generated identity constraints are supported
                expression.set("kind", exp.DataType.build("bigint"))

            return super().columndef_sql(expression, sep)

        def generatedasidentitycolumnconstraint_sql(
            self, expression: exp.GeneratedAsIdentityColumnConstraint
        ) -> str:
            expression.set("this", True)  # trigger ALWAYS in super class
            return super().generatedasidentitycolumnconstraint_sql(expression)

        def floor_sql(self, expression: exp.Floor) -> str:
            """
            Custom handler for FLOOR in Databricks.
            If FLOOR wraps TO_UNIX_TIMESTAMP(...)/1000 or UNIX_TIMESTAMP(...), unwrap it.
            """
            if self.from_dialect == "e6":
                inner_expr = expression.this
                # Case 1: FLOOR(TO_UNIX_TIMESTAMP(...)/1000) -> TO_UNIX_TIMESTAMP(...)/1000
                if isinstance(inner_expr, exp.Div):
                    left = inner_expr.this
                    right = inner_expr.expression

                    # Check if left side is TimeToUnix/StrToUnix and right side is 1000
                    if (
                        isinstance(left, (exp.TimeToUnix, exp.StrToUnix))
                        and isinstance(right, exp.Literal)
                        and right.this == "1000"
                    ):
                        # Return the division without FLOOR wrapper
                        return self.sql(inner_expr)

                    # Also check for Anonymous TO_UNIX_TIMESTAMP for backwards compatibility
                    if (
                        isinstance(left, exp.Anonymous)
                        and left.this == "TO_UNIX_TIMESTAMP"
                        and isinstance(right, exp.Literal)
                        and right.this == "1000"
                    ):
                        # Return the division without FLOOR wrapper
                        return self.sql(inner_expr)

                # Case 2: FLOOR(TimeToUnix/StrToUnix(...)) -> UNIX_TIMESTAMP(...)
                if isinstance(inner_expr, (exp.TimeToUnix, exp.StrToUnix)):
                    # Return without FLOOR wrapper, explicitly as UNIX_TIMESTAMP
                    return self.func("UNIX_TIMESTAMP", inner_expr.this)

                # Case 3: FLOOR(UNIX_TIMESTAMP(...)) -> UNIX_TIMESTAMP(...)
                if isinstance(inner_expr, exp.Anonymous) and inner_expr.this == "UNIX_TIMESTAMP":
                    # Return just the UNIX_TIMESTAMP without FLOOR wrapper
                    return self.func("UNIX_TIMESTAMP", *inner_expr.expressions)

                # Default FLOOR behavior for other cases
                return self.func("FLOOR", expression.this)

            else:
                return super().ceil_floor(expression)

        def jsonpath_sql(self, expression: exp.JSONPath) -> str:
            expression.set("escape", None)
            return super().jsonpath_sql(expression)
