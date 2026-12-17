from __future__ import annotations

import os
import typing as t

from sqlglot import exp, generator, parser, tokens, transforms
from sqlglot.dialects import databricks
from sqlglot.dialects.dialect import (
    Dialect,
    NormalizationStrategy,
    binary_from_function,
    date_trunc_to_time,
    build_formatted_time,
    max_or_greatest,
    min_or_least,
    rename_func,
    timestrtotime_sql,
    datestrtodate_sql,
    trim_sql,
)
from sqlglot.helper import is_float, is_int, seq_get, apply_index_offset
from sqlglot.tokens import TokenType
from sqlglot.parser import build_coalesce
from typing import Any, Optional

# Opt-in hybrid multidialect path (see converter_api._hybrid / HYBRID_MULTIDIALECT). When on,
# a function Postgres didn't recognize (exp.Anonymous) on the postgres path is treated as a
# Databricks tell: the anonymous_sql generator reparses it in the Databricks dialect and emits
# it with from_dialect="databricks" so its args/semantics are Databricks-correct.
HYBRID_MULTIDIALECT = os.getenv("HYBRID_MULTIDIALECT", "false").lower() == "true"

# Databricks functions unknown to Postgres whose second argument is a date format
DATABRICKS_FORMAT_FUNCS = {"DATE_FORMAT", "FROM_UNIXTIME", "TO_UNIX_TIMESTAMP", "UNIX_TIMESTAMP"}

# Every byte except the ones E6 indent's in-quote tracking looks at (", ` and newline).
_NOT_QUOTE_OR_NEWLINE = bytes(b for b in range(256) if b not in b'"`\n')


def _has_odd_quote_line(sql: str) -> bool:
    """Whether any line has an odd number of " or ` characters (toggling E6 indent's state)."""
    # UTF-8 multi-byte sequences never contain these ASCII bytes, so line/quote counts are kept.
    quotes = sql.encode("utf-8", "surrogatepass").translate(None, _NOT_QUOTE_OR_NEWLINE)
    # Each line is now a run of quotes; removing pairs leaves one quote on an odd line.
    return b'"' in quotes.replace(b"`", b"").replace(b'""', b"") or b"`" in quotes.replace(
        b'"', b""
    ).replace(b"``", b"")


if t.TYPE_CHECKING:
    from sqlglot._typing import E


def epoch_cast_to_ts_e6(expression: exp.Expression) -> exp.Expression:
    """Replace 'epoch' in casts by the E6-specific ISO timestamp literal."""
    if (
        isinstance(expression, (exp.Cast, exp.TryCast))
        and expression.name.lower() == "epoch"
        and expression.to.this in exp.DataType.TEMPORAL_TYPES
    ):
        expression.this.replace(exp.Literal.string("1970-01-01T00:00:00.000"))
    return expression


def _to_int(expression: exp.Expression) -> exp.Expression:
    if not expression.type:
        from sqlglot.optimizer.annotate_types import annotate_types

        annotate_types(expression)
    if expression.type and expression.type.this not in exp.DataType.INTEGER_TYPES:
        return exp.cast(expression, to=exp.DataType.Type.BIGINT)
    return expression


def _build_date(args: t.List[exp.Expression]) -> exp.Expression:
    this = seq_get(args, 0)
    return exp.Date(this=this)


def _build_datetime(
    name: str, kind: exp.DataType.Type, safe: bool = False
) -> t.Callable[[t.List], exp.Func]:
    """
    This function creates a builder that handles various scenarios for converting or parsing DATETIME values in
    SQL expressions. It’s particularly useful for SQL dialect conversions or transpiling SQL queries from
    one dialect to another.

    :param name: The name of the SQL function (e.g., TO_TIME or TO_DATE).
    :param kind: The type of the target data (e.g., TIMESTAMP, DATE), represented by exp.DataType.Type.
    :param safe: A boolean flag indicating whether to use a “safe” mode for the resulting expression.

    :return: A callable function that takes a list of arguments (args) and returns an SQL expression (exp.Func)

    """

    def _builder(args: t.List) -> exp.Func:
        """
        This is the main logic that processes the arguments and constructs the SQL expression.

        :param args: A list of arguments passed to the SQL function.
        :return: An SQL expression (exp.Func) based on the arguments and the target data type.
        """
        # Retrieve the first argument from the list, if available.
        value = seq_get(args, 0)

        # Determine if the argument is an integer literal.
        int_value = value is not None and is_int(value.name)

        # Handle cases where the argument is a literal value.
        if isinstance(value, exp.Literal):
            # If there's only one string argument and it's not an integer,
            # cast it to the target data type (e.g., CAST('01:02:03' AS TIMESTAMP)).
            if len(args) == 1 and value.is_string and not int_value:
                return exp.cast(value, kind)

            # Handle cases where the target type is TIMESTAMP.
            if kind == exp.DataType.Type.TIMESTAMP:
                # If the value is an integer, interpret it as a Unix timestamp.
                if int_value:
                    return exp.UnixToTime(this=value, scale=seq_get(args, 1))

                # If the value is not a float, format it into a standard datetime expression.
                if not is_float(value.this):
                    return build_formatted_time(exp.StrToTime, "snowflake")(args)

        # Handle cases where the target type is DATE and the value is not an integer.
        if kind == exp.DataType.Type.DATE and not int_value:
            # Format the expression using a helper function to create a TsOrDsToDate expression.
            formatted_exp = build_formatted_time(exp.TsOrDsToDate, "E6")(args)

            # Set the "safe" flag on the resulting expression if specified.
            formatted_exp.set("safe", safe)
            return formatted_exp

        # Default case: Return a generic SQL function with the given name and arguments.
        return exp.Anonymous(this=name, expressions=args)

    # Return the builder function, which can be called with arguments to construct SQL expressions.
    return _builder


def _build_timestamp(args: t.List[exp.Expression]) -> exp.Expression:
    this = seq_get(args, 0)
    return exp.Timestamp(this=this)


def _build_with_arg_as_text(
    klass: t.Type[exp.Expression],
) -> t.Callable[[t.List[exp.Expression]], exp.Expression]:
    def _parse(args: t.List[exp.Expression]) -> exp.Expression:
        this = seq_get(args, 0)

        if this and not this.is_string:
            this = exp.cast(this, exp.DataType.Type.TEXT)

        expression = seq_get(args, 1)
        kwargs = {"this": this}

        if expression:
            kwargs["expression"] = expression

        return klass(**kwargs)

    return _parse


def _build_from_unixtime_withunit(args: t.List[exp.Expression]) -> exp.Func:
    this = seq_get(args, 0)
    unit = seq_get(args, 1)

    # if unit is None or unit.this.lower() not in {'seconds', 'milliseconds'}:
    #     raise ValueError(f"Unsupported unit for FROM_UNIXTIME_WITHUNIT: {unit if unit else 'Nothing'}")

    return exp.UnixToTime(this=this, scale=unit)


def _build_formatted_time_with_or_without_zone(
    exp_class: t.Type[E], default: t.Optional[bool | str] = None
) -> t.Callable[[t.List], E]:
    """Helper used for time expressions with optional time zone.

    Args:
        exp_class: the expression class to instantiate.
        dialect: target sql dialect.
        default: the default format, True being time.

    Returns:
        A callable that can be used to return the appropriately formatted time expression with zone.
    """

    def _builder(args: t.List):
        if len(args) == 2:
            return exp_class(
                this=seq_get(args, 1),
                format=format_time_for_parsefunctions(
                    seq_get(args, 0) or (E6().TIME_FORMAT if default is True else default or None)
                ),
            )
        return exp_class(
            this=seq_get(args, 1),
            format=format_time_for_parsefunctions(
                seq_get(args, 0) or (E6().TIME_FORMAT if default is True else default or None)
            ),
            zone=seq_get(args, 2),
        )

    return _builder


def build_datediff(expression_class: t.Type[E]) -> t.Callable[[t.List], E]:
    def _builder(args: t.List) -> E:
        # If there are only two arguments, assume the unit is 'day'
        if len(args) == 2:
            date_expr1 = args[0]
            date_expr2 = args[1]
            unit = exp.Literal.string("day")  # Default unit when not provided
        elif len(args) == 3:
            # Databricks date_diff(unit, start, end): the unit is always the first argument.
            unit = args[0]
            date_expr1 = args[2]
            date_expr2 = args[1]
        else:
            raise ValueError("Incorrect number of arguments for DATEDIFF function")

        return expression_class(this=date_expr1, expression=date_expr2, unit=unit)

    return _builder


def _build_to_unix_timestamp(args: t.List[exp.Expression]) -> exp.Func:
    if len(args) == 2:
        return exp.Anonymous(this="TO_UNIX_TIMESTAMP", expressions=args)
    value = seq_get(args, 0)

    # If value is a string literal, cast it to TIMESTAMP
    if isinstance(value, exp.Literal) and value.is_string:
        value = exp.Cast(this=value, to=exp.DataType(this="TIMESTAMP"))

    # Check if the value is a cast to TIMESTAMP
    # if not (isinstance(value, exp.Cast) and value.to.is_type(exp.DataType.Type.TIMESTAMP)):
    #     raise ValueError("Argument for TO_UNIX_TIMESTAMP must be of type TIMESTAMP")

    return exp.TimeToUnix(this=value)


def _build_trim(args: t.List, is_left: bool = True):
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


def _build_convert_timezone(args: t.List) -> exp.Anonymous | exp.AtTimeZone:
    if len(args) == 3:
        return exp.Anonymous(this="CONVERT_TIMEZONE", expressions=args)
    return exp.AtTimeZone(this=seq_get(args, 1), zone=seq_get(args, 0))


def _build_datetime_for_DT(args: t.List) -> exp.AtTimeZone:
    if len(args) == 1:
        return exp.AtTimeZone(this=seq_get(args, 0), zone="UTC")
    return exp.AtTimeZone(this=seq_get(args, 0), zone=seq_get(args, 1))


def _parse_to_date(args: t.List) -> exp.TsOrDsToDate:
    date_expr = seq_get(args, 0)
    format_expr = seq_get(args, 1)
    if not format_expr:
        return exp.TsOrDsToDate(this=date_expr)
    return exp.TsOrDsToDate(this=date_expr, format=E6().convert_format_time(expression=format_expr))


def _parse_filter_array(args: t.List) -> exp.ArrayFilter:
    """
    Parses the FILTER_ARRAY function, ensuring that the lambda expression
    does not contain aggregate functions, as they are not supported in this context.

    TODO:: Need to discuss with Adithya, how we have tested this function & why we have passed `self` in the
            `seq_get` functions. It look incorrect to me
        I saw this type of pattern in methods of parser class. self is happening to be a list of args that are being sent.
         In order to get 1 arg, 2nd arg i am using `seq_get`. I donot know exactly why self is being list of two arguments. Need to deep dive on that.

    What This Function Does

        1.	Purpose:
            •	Parses a FILTER_ARRAY SQL function.
            •	Ensures that the lambda expression used in the FILTER_ARRAY does not contain aggregate functions, as these are not supported.
        2.	Key Logic:
            •	Extracts the array and lambda expressions from the arguments.
            •	Recursively checks if the lambda expression or its children contain any aggregate functions.
            •	Raises an error if aggregates are found; otherwise, it constructs and returns an ArrayFilter expression.
        3.	Why Check for Aggregates?
            •	Certain SQL dialects or use cases may not allow aggregate functions (e.g., SUM, MAX) inside lambda functions used in filter contexts. This ensures compliance with these rules.

    Example Usage

    Input SQL:

    FILTER_ARRAY(my_array, x -> x > 5)

    Process:
        1.	Extract Components:
            •	my_array is the array expression.
            •	x -> x > 5 is the lambda expression.
        2.	Check for Aggregates:
            •	The lambda expression (x > 5) is inspected to ensure it doesn’t include aggregate functions like SUM(x) or MAX(x).
        3.	Return Value:
            •	If no aggregates are found, the function returns an ArrayFilter object equivalent to:

    exp.ArrayFilter(this=my_array, expression=lambda_expr)

    """

    def contains_aggregate(node: exp.Expression) -> bool:
        """
        Recursively checks if the given node or any of its children
        contain an aggregate function.
        """
        if isinstance(node, exp.AggFunc):
            return True

        if not isinstance(node, exp.Expression):
            return False

        # Recursively check all child nodes.
        return any(contains_aggregate(child) for child in node.args.values())

    # Retrieve the array expression and the lambda expression from the arguments.
    array_expr = seq_get(args, 0)  # TODO:: Need to test this
    lambda_expr = seq_get(args, 1)  # TODO:: Need to test this

    if lambda_expr is None:
        raise ValueError("Lambda expression must be provided")

    # Get the root node of the lambda expression.
    root_node = lambda_expr.args.get("this")

    # If the lambda expression contains an aggregate function, raise a ValueError.
    if contains_aggregate(root_node):
        raise ValueError(
            "Lambda expressions in filter functions are not supported in 'IN' clause or on aggregate functions"
        )

    # Return an ArrayFilter expression with the parsed array and lambda expressions.
    return exp.ArrayFilter(this=array_expr, expression=lambda_expr)


def _build_regexp_count(args: t.List) -> exp.Anonymous | exp.RegexpCount:
    if len(args) == 2:
        return exp.RegexpCount(this=seq_get(args, 0), expression=seq_get(args, 1))
    else:
        return exp.Anonymous(this="REGEXP_COUNT", expressions=args)


def format_time_for_parsefunctions(expression):
    format_str = expression.this if isinstance(expression, exp.Literal) else expression
    for key, value in E6().TIME_MAPPING_FOR_PARSE_FUNCTIONS.items():
        format_str = format_str.replace(key, value)
    return format_str


def _is_variant_root(node):
    # A value that is already parsed-JSON / VARIANT. A bracket index on such a
    # value is JSON-path navigation, not array ELEMENT_AT.
    if isinstance(node, exp.ParseJSON):
        return True
    if isinstance(node, exp.JSONExtract) and node.args.get("variant_extract"):
        return True
    if isinstance(node, exp.Bracket):
        return _is_variant_root(node.this)
    # A cast of a variant (e.g. PARSE_JSON(c)::ARRAY) is still a variant root for the
    # purpose of folding a following [i] index into the JSON path.
    if isinstance(node, exp.Cast):
        return _is_variant_root(node.this)
    return False


def _variant_root_value(node):
    # Strip a variant-preserving cast (e.g. ::ARRAY) so the folded json_extract runs
    # on the underlying variant. E6 has no CAST(... AS ARRAY); the cast is redundant
    # for JSON-path navigation.
    while isinstance(node, exp.Cast) and _is_variant_root(node.this):
        node = node.this
    return node


def _bracket_path_segments(bracket):
    # Convert a Bracket's subscripts into JSON path segments ([0] -> subscript,
    # ['k'] -> key) so they can be folded into a json_extract path.
    segments = []
    for index in bracket.expressions:
        if isinstance(index, exp.Literal) and not index.args.get("is_string"):
            segments.append(exp.JSONPathSubscript(this=int(index.name)))
        else:
            segments.append(exp.JSONPathKey(this=index.name))
    return segments


def _variant_extract_parts(expression):
    # Resolve a Snowflake variant navigation (PARSE_JSON(c)[0]:id,
    # PARSE_JSON(c):[0]:id, PARSE_JSON(c)::ARRAY[0]:id) into (root, segments) where
    # `root` is the underlying variant (any redundant ::ARRAY cast stripped) and
    # `segments` are the ordered JSON-path steps. Returns None if not a variant root.
    this = expression.this
    path = expression.expression

    if isinstance(this, exp.Bracket) and _is_variant_root(this.this):
        # A leading [i] index on the variant root (PARSE_JSON(c)[0]:id) — fold the
        # bracket index in front of the colon path.
        root = _variant_root_value(this.this)
        lead = _bracket_path_segments(this)
    elif _is_variant_root(this):
        root = _variant_root_value(this)
        lead = []
    else:
        return None

    tail = []
    if isinstance(path, exp.JSONPath):
        tail = [seg for seg in path.expressions if not isinstance(seg, exp.JSONPathRoot)]

    return root, [*lead, *tail]


def _is_variant_colon_extract(node):
    # True for a JSONExtract that navigates a parsed-JSON/variant root, i.e. one that
    # E6 renders with colon syntax (so its wrapping CAST keeps the ::TYPE postfix form).
    return (
        isinstance(node, exp.JSONExtract)
        and bool(node.args.get("variant_extract"))
        and _variant_extract_parts(node) is not None
    )


def add_single_quotes(expression) -> str:
    quoted_str = f"'{expression}'"
    return quoted_str


def unit_to_str(expression: exp.Expression, default: str = "DAY") -> t.Optional[exp.Expression]:
    unit = expression.args.get("unit")

    if isinstance(unit, exp.Placeholder):
        return unit
    if unit:
        unit_name_new = unit.name.replace("SQL_TSI_", "")
        return exp.Literal.string(unit_name_new)
    return exp.Literal.string(default) if default else None


def make_interval_sql(self: E6.Generator, expression: exp.MakeInterval) -> str:
    """
    Convert MakeInterval to E6 format using exp.Interval objects.

    Handles:
    - make_interval(100, 11) -> INTERVAL '100 YEAR' + INTERVAL '11 MONTH'
    - make_interval(100, null) -> NULL (any null arg returns NULL)
    - make_interval() -> INTERVAL 0 SECOND
    - make_interval(1,2,3,4,col) -> INTERVAL '1 YEAR' + ... + INTERVAL "col" HOUR
    """
    unit_order = [
        ("year", "YEAR"),
        ("month", "MONTH"),
        ("week", "WEEK"),
        ("day", "DAY"),
        ("hour", "HOUR"),
        ("minute", "MINUTE"),
        ("second", "SECOND"),
    ]

    intervals = []
    for arg_key, unit_name in unit_order:
        value = expression.args.get(arg_key)
        if value is None:
            continue
        if isinstance(value, exp.Null):
            return self.sql(exp.Null())
        if isinstance(value, exp.Kwarg):
            value = value.expression

        # Build exp.Interval and use interval_sql to generate the SQL
        interval_expr = exp.Interval(this=value, unit=exp.var(unit_name))
        intervals.append(self.interval_sql(interval_expr))

    if not intervals:
        return "INTERVAL 0 SECOND"

    return " + ".join(intervals)


def _trim_sql(self: E6.Generator, expression: exp.Trim) -> str:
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


def build_locate_strposition(args: t.List):
    if len(args) == 2:
        return exp.StrPosition(
            this=seq_get(args, 1),
            substr=seq_get(args, 0),
        )
    return exp.StrPosition(
        this=seq_get(args, 1),
        substr=seq_get(args, 0),
        position=seq_get(args, 2),
    )


# Reserved words quoted by E6.quote_identifier. Built once at import instead of per call.
E6_KEYWORDS_TO_QUOTE = frozenset(
    {
        "ABS",
        "ABSENT",
        "ABSOLUTE",
        "ACTION",
        "ADA",
        "ADD",
        "ADMIN",
        "AFTER",
        "ALL",
        "ALLOCATE",
        "ALLOW",
        "ALTER",
        "ALWAYS",
        "AND",
        "ANY",
        "APPLY",
        "ARE",
        "ARRAY",
        "ARRAY_AGG",
        "ARRAY_CONCAT_AGG",
        "ARRAY_MAX_CARDINALITY",
        "AS",
        "ASC",
        "ASENSITIVE",
        "ASSERTION",
        "ASSIGNMENT",
        "ASYMMETRIC",
        "AT",
        "ATOMIC",
        "ATTRIBUTE",
        "ATTRIBUTES",
        "AUTHORIZATION",
        "AVG",
        "BEFORE",
        "BEGIN",
        "BEGIN_FRAME",
        "BEGIN_PARTITION",
        "BERNOULLI",
        "BETWEEN",
        "BIGINT",
        "BINARY",
        "BIT",
        "BLOB",
        "BOOLEAN",
        "BOTH",
        "BREADTH",
        "BY",
        "C",
        "CALL",
        "CALLED",
        "CARDINALITY",
        "CASCADE",
        "CASCADED",
        "CASE",
        "CAST",
        "CATALOG",
        "CATALOG_NAME",
        "CEIL",
        "CEILING",
        "CENTURY",
        "CHAIN",
        "CHAR",
        "CHAR_LENGTH",
        "CHARACTER",
        "CHARACTER_LENGTH",
        "CHARACTER_SET_CATALOG",
        "CHARACTER_SET_NAME",
        "CHARACTER_SET_SCHEMA",
        "CHARACTERISTICS",
        "CHARACTERS",
        "CHECK",
        "CLASSIFIER",
        "CLASS_ORIGIN",
        "CLOB",
        "CLOSE",
        "COALESCE",
        "COBOL",
        "COLLATE",
        "COLLATION",
        "COLLATION_CATALOG",
        "COLLATION_NAME",
        "COLLATION_SCHEMA",
        "COLLECT",
        "COLUMN",
        "COLUMN_NAME",
        "COMMAND_FUNCTION",
        "COMMAND_FUNCTION_CODE",
        "COMMIT",
        "COMMITTED",
        "CONDITION",
        "CONDITIONAL",
        "COMMENT",
        "CONDITION_NUMBER",
        "CONNECT",
        "CONNECTION",
        "CONNECTION_NAME",
        "CONSTRAINT",
        "CONSTRAINT_CATALOG",
        "CONSTRAINT_NAME",
        "CONSTRAINT_SCHEMA",
        "CONSTRAINTS",
        "CONSTRUCTOR",
        "CONTAINS",
        "CONTINUE",
        "CONVERT",
        "CORR",
        "CORRESPONDING",
        "COUNT",
        "COVAR_POP",
        "COVAR_SAMP",
        "CREATE",
        "CROSS",
        "CUBE",
        "CUME_DIST",
        "CURRENT",
        "CURRENT_CATALOG",
        "CURRENT_DATE",
        "CURRENT_DEFAULT_TRANSFORM_GROUP",
        "CURRENT_PATH",
        "CURRENT_ROLE",
        "CURRENT_ROW",
        "CURRENT_SCHEMA",
        "CURRENT_TIME",
        "CURRENT_TIMESTAMP",
        "CURRENT_TRANSFORM_GROUP_FOR_TYPE",
        "CURRENT_USER",
        "CURSOR",
        "CURSOR_NAME",
        "CYCLE",
        "DATA",
        "DATABASE",
        "DATE",
        "DATETIME_INTERVAL_CODE",
        "DATETIME_INTERVAL_PRECISION",
        "DAY",
        "DAYS",
        "DEALLOCATE",
        "DEC",
        "DECADE",
        "DECIMAL",
        "DECLARE",
        "DEFAULT_",
        "DEFAULTS",
        "DEFERRABLE",
        "DEFERRED",
        "DEFINE",
        "DEFINED",
        "DEFINER",
        "DEGREE",
        "DELETE",
        "DENSE_RANK",
        "DEPTH",
        "DEREF",
        "DERIVED",
        "DESC",
        "DESCRIBE",
        "DESCRIPTION",
        "DESCRIPTOR",
        "DETERMINISTIC",
        "DIAGNOSTICS",
        "DISALLOW",
        "DISCONNECT",
        "DISPATCH",
        "DISTINCT",
        "DOMAIN",
        "DOT_FORMAT",
        "DOUBLE",
        "DOW",
        "DOY",
        "DROP",
        "DYNAMIC",
        "DYNAMIC_FUNCTION",
        "DYNAMIC_FUNCTION_CODE",
        "EACH",
        "ELEMENT",
        "ELSE",
        "EMPTY",
        "ENCODING",
        "END",
        "END_EXEC",
        "END_FRAME",
        "END_PARTITION",
        "EPOCH",
        "EQUALS",
        "ERROR",
        "ESCAPE",
        "EVERY",
        "EXCEPT",
        "EXCEPTION",
        "EXCLUDE",
        "EXCLUDING",
        "EXEC",
        "EXECUTE",
        "EXISTS",
        "EXP",
        "EXPLAIN",
        "EXTEND",
        "EXTERNAL",
        "EXTRACT",
        "FALSE",
        "FETCH",
        "FILTER",
        "FINAL",
        "FIRST",
        "FIRST_VALUE",
        "FLOAT",
        "FLOOR",
        "FOLLOWING",
        "FOR",
        "FORMAT",
        "FOREIGN",
        "FORTRAN",
        "FOUND",
        "FRAC_SECOND",
        "FRAME_ROW",
        "FREE",
        "FROM",
        "FULL",
        "FUNCTION",
        "FUSION",
        "G",
        "GENERAL",
        "GENERATED",
        "GEOMETRY",
        "GET",
        "GLOBAL",
        "GO",
        "GOTO",
        "GRANT",
        "GRANTED",
        "GROUP",
        "GROUP_CONCAT",
        "GROUPING",
        "GROUPS",
        "HAVING",
        "HIERARCHY",
        "HOLD",
        "HOP",
        "HOUR",
        "HOURS",
        "IDENTITY",
        "IGNORE",
        "ILIKE",
        "IMMEDIATE",
        "IMMEDIATELY",
        "IMPLEMENTATION",
        "IMPORT",
        "IN",
        "INCLUDE",
        "INCLUDING",
        "INCREMENT",
        "INDICATOR",
        "INITIAL",
        "INITIALLY",
        "INNER",
        "INOUT",
        "INPUT",
        "INSENSITIVE",
        "INSERT",
        "INSTANCE",
        "INSTANTIABLE",
        "INT",
        "INTEGER",
        "INTERSECT",
        "INTERSECTION",
        "INTERVAL",
        "INTO",
        "INVOKER",
        "IS",
        "ISODOW",
        "ISOYEAR",
        "ISOLATION",
        "JAVA",
        "JOIN",
        "JSON",
        "JSON_ARRAY",
        "JSON_ARRAYAGG",
        "JSON_EXISTS",
        "JSON_OBJECT",
        "JSON_OBJECTAGG",
        "JSON_QUERY",
        "JSON_VALUE",
        "K",
        "KEY",
        "KEY_MEMBER",
        "KEY_TYPE",
        "LABEL",
        "LAG",
        "LANGUAGE",
        "LARGE",
        "LAST",
        "LAST_VALUE",
        "LATERAL",
        "LEAD",
        "LEADING",
        "LEFT",
        "LENGTH",
        "LEVEL",
        "LIBRARY",
        "LIKE",
        "LIKE_REGEX",
        "LIMIT",
        "TOP",
        "LN",
        "LOCAL",
        "LOCALTIME",
        "LOCALTIMESTAMP",
        "LOCATOR",
        "LOCATION",
        "LOWER",
        "M",
        "MAP",
        "MATCH",
        "MATCHED",
        "MATCHES",
        "MATCH_NUMBER",
        "MATCH_RECOGNIZE",
        "MAX",
        "MAXVALUE",
        "MEASURES",
        "MEMBER",
        "MERGE",
        "MESSAGE_LENGTH",
        "MESSAGE_OCTET_LENGTH",
        "MESSAGE_TEXT",
        "METHOD",
        "MICROSECOND",
        "MILLISECOND",
        "MILLISECONDS",
        "MILLENNIUM",
        "MIN",
        "MINUTE",
        "MINUTES",
        "MINVALUE",
        "MOD",
        "MODEL",
        "MODIFIES",
        "MODULE",
        "MONTH",
        "MONTHS",
        "MORE_",
        "MULTISET",
        "MUMPS",
        "NAME",
        "NAMES",
        "NANOSECOND",
        "NATIONAL",
        "NATURAL",
        "NCHAR",
        "NCLOB",
        "NESTING",
        "NEW",
        "NEXT",
        "NO",
        "NONE",
        "NORMALIZE",
        "NORMALIZED",
        "NOT",
        "NTH_VALUE",
        "NTILE",
        "NULL",
        "NULLABLE",
        "NULLIF",
        "NULLS",
        "NUMBER",
        "NUMERIC",
        "OBJECT",
        "OCCURRENCES_REGEX",
        "OCTET_LENGTH",
        "OCTETS",
        "OF",
        "OFFSET",
        "OLD",
        "OMIT",
        "ON",
        "ONE",
        "ONLY",
        "OPEN",
        "OPTION",
        "OPTIONS",
        "OR",
        "ORDER",
        "ORDERING",
        "ORDINALITY",
        "OTHERS",
        "OUT",
        "OUTER",
        "OUTPUT",
        "OVER",
        "OVERLAPS",
        "OVERLAY",
        "OVERRIDING",
        "PAD",
        "PARAMETER",
        "PARAMETER_MODE",
        "PARAMETER_NAME",
        "PARAMETER_ORDINAL_POSITION",
        "PARAMETER_SPECIFIC_CATALOG",
        "PARAMETER_SPECIFIC_NAME",
        "PARAMETER_SPECIFIC_SCHEMA",
        "PARTIAL",
        "PARTITION",
        "PASCAL",
        "PASSING",
        "PASSTHROUGH",
        "PAST",
        "PATH",
        "PATTERN",
        "PER",
        "PERCENT",
        "PERCENTILE_CONT",
        "PERCENTILE_DISC",
        "PERCENT_RANK",
        "PERIOD",
        "PERMUTE",
        "PIVOT",
        "PLACING",
        "PLAN",
        "PLI",
        "PORTION",
        "POSITION",
        "POSITION_REGEX",
        "POWER",
        "PRECEDES",
        "PRECEDING",
        "PRECISION",
        "PREPARE",
        "PRESERVE",
        "PREV",
        "PRIMARY",
        "PRIOR",
        "PRIVILEGES",
        "PROCEDURE",
        "PUBLIC",
        "QUARTER",
        "RANGE",
        "RANK",
        "READ",
        "READS",
        "REAL",
        "RECURSIVE",
        "REF",
        "REFERENCES",
        "REFERENCING",
        "REGR_AVGX",
        "REGR_AVGY",
        "REGR_COUNT",
        "REGR_INTERCEPT",
        "REGR_R2",
        "REGR_SLOPE",
        "REGR_SXX",
        "REGR_SXY",
        "REGR_SYY",
        "RELATIVE",
        "RELEASE",
        "REPEATABLE",
        "REPLACE",
        "RESET",
        "RESPECT",
        "RESTART",
        "RESTRICT",
        "RESULT",
        "RETURN",
        "RETURNED_CARDINALITY",
        "RETURNED_LENGTH",
        "RETURNED_OCTET_LENGTH",
        "RETURNED_SQLSTATE",
        "RETURNING",
        "RETURNS",
        "REVOKE",
        "RIGHT",
        "RLIKE",
        "ROLE",
        "ROLLBACK",
        "ROLLUP",
        "ROUTINE",
        "ROUTINE_CATALOG",
        "ROUTINE_NAME",
        "ROUTINE_SCHEMA",
        "ROW",
        "ROW_COUNT",
        "ROW_NUMBER",
        "ROWS",
        "RUNNING",
        "SAVEPOINT",
        "SCALAR",
        "SCALE",
        "SCHEMA",
        "SCHEMA_NAME",
        "SCOPE",
        "SCOPE_CATALOGS",
        "SCOPE_NAME",
        "SCOPE_SCHEMA",
        "SCROLL",
        "SEARCH",
        "SECOND",
        "SECONDS",
        "SECTION",
        "SECURITY",
        "SEEK",
        "SELECT",
        "SELF",
        "SENSITIVE",
        "SEPARATOR",
        "SEQUENCE",
        "SERIALIZABLE",
        "SERVER",
        "SERVER_NAME",
        "SESSION",
        "SESSION_USER",
        "SET",
        "SETS",
        "SET_MINUS",
        "SHOW",
        "SIMILAR",
        "SIMPLE",
        "SIZE",
        "SKIP_",
        "SMALLINT",
        "SOME",
        "SOURCE",
        "SPACE",
        "SPECIFIC",
        "SPECIFIC_NAME",
        "SPECIFICTYPE",
        "SQL",
        "SQLEXCEPTION",
        "SQLSTATE",
        "SQLWARNING",
        "SQL_BIGINT",
        "SQL_BINARY",
        "SQL_BIT",
        "SQL_BLOB",
        "SQL_BOOLEAN",
        "SQL_CHAR",
        "SQL_CLOB",
        "SQL_DATE",
        "SQL_DECIMAL",
        "SQL_DOUBLE",
        "SQL_FLOAT",
        "SQL_INTEGER",
        "SQL_INTERVAL_DAY",
        "SQL_INTERVAL_DAY_TO_HOUR",
        "SQL_INTERVAL_DAY_TO_MINUTE",
        "SQL_INTERVAL_DAY_TO_SECOND",
        "SQL_INTERVAL_HOUR",
        "SQL_INTERVAL_HOUR_TO_MINUTE",
        "SQL_INTERVAL_HOUR_TO_SECOND",
        "SQL_INTERVAL_MINUTE",
        "SQL_INTERVAL_MINUTE_TO_SECOND",
        "SQL_INTERVAL_MONTH",
        "SQL_INTERVAL_SECOND",
        "SQL_INTERVAL_YEAR",
        "SQL_INTERVAL_YEAR_TO_MONTH",
        "SQL_LONGVARBINARY",
        "SQL_LONGVARCHAR",
        "SQL_LONGVARNCHAR",
        "SQL_NCHAR",
        "SQL_NCLOB",
        "SQL_NUMERIC",
        "SQL_NVARCHAR",
        "SQL_REAL",
        "SQL_SMALLINT",
        "SQL_TIME",
        "SQL_TIMESTAMP",
        "SQL_TINYINT",
        "SQL_TSI_DAY",
        "SQL_TSI_FRAC_SECOND",
        "SQL_TSI_HOUR",
        "SQL_TSI_MICROSECOND",
        "SQL_TSI_MINUTE",
        "SQL_TSI_MONTH",
        "SQL_TSI_QUARTER",
        "SQL_TSI_SECOND",
        "SQL_TSI_WEEK",
        "SQL_TSI_YEAR",
        "SQL_VARBINARY",
        "SQL_VARCHAR",
        "SQRT",
        "START",
        "STATE",
        "STATEMENT",
        "STATIC",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "STREAM",
        "STRING_AGG",
        "STRUCTURE",
        "STYLE",
        "SUBCLASS_ORIGIN",
        "SUBMULTISET",
        "SUBSET",
        "SUBSTITUTE",
        "SUBSTRING",
        "SUBSTRING_REGEX",
        "SUCCEEDS",
        "SUM",
        "SYMMETRIC",
        "SYSTEM",
        "SYSTEM_TIME",
        "SYSTEM_USER",
        "TABLE",
        "TABLE_NAME",
        "TABLESAMPLE",
        "TEMPORARY",
        "THEN",
        "TIES",
        "TIME",
        "TIMESTAMP",
        "TIMESTAMP_TZ",
        "TIMESTAMPADD",
        "TIMESTAMPDIFF",
        "TIMEZONE_HOUR",
        "TIMEZONE_MINUTE",
        "TINYINT",
        "TO",
        "TOP_LEVEL_COUNT",
        "TRAILING",
        "TRANSACTION",
        "TRANSACTIONS_ACTIVE",
        "TRANSACTIONS_COMMITTED",
        "TRANSACTIONS_ROLLED_BACK",
        "TRANSFORM",
        "TRANSFORMS",
        "TRANSLATE",
        "TRANSLATE_REGEX",
        "TRANSLATION",
        "TREAT",
        "TRIGGER",
        "TRIGGER_CATALOG",
        "TRIGGER_NAME",
        "TRIGGER_SCHEMA",
        "TRIM",
        "TRIM_ARRAY",
        "TRUE",
        "TRUNCATE",
        "TRY_CAST",
        "TUMBLE",
        "TYPE",
        "UESCAPE",
        "UNBOUNDED",
        "UNCOMMITTED",
        "UNCONDITIONAL",
        "UNDER",
        "UNION",
        "UNIQUE",
        "UNKNOWN",
        "UNPIVOT",
        "UNNAMED",
        "UNNEST",
        "UPDATE",
        "UPPER",
        "UPSERT",
        "USAGE",
        "USER",
        "USER_DEFINED_TYPE_CATALOG",
        "USER_DEFINED_TYPE_CODE",
        "USER_DEFINED_TYPE_NAME",
        "USER_DEFINED_TYPE_SCHEMA",
        "USING",
        "UTF8",
        "UTF16",
        "UTF32",
        "VALUE",
        "VALUES",
        "VALUE_OF",
        "VAR_POP",
        "VAR_SAMP",
        "VARBINARY",
        "VARCHAR",
        "VARYING",
        "VERSION",
        "VERSIONING",
        "VIEW",
        "WEEK",
        "WHEN",
        "WHENEVER",
        "WHERE",
        "WIDTH_BUCKET",
        "WINDOW",
        "WITH",
        "WITHIN",
        "WITHOUT",
        "WORK",
        "WRAPPER",
        "WRITE",
        "XML",
        "YEAR",
        "YEARS",
        "ZONE",
    }
)


class E6(Dialect):
    """
    The E6 Dialect for SQLGlot, customized for specific SQL syntax and behavior.
    This class defines strategies, mappings, and tokenization rules unique to the E6 dialect.
    """

    PRESERVE_ORIGINAL_NAMES = True

    # Strategy to normalize keywords: Here, keywords will be converted to lowercase.
    NORMALIZATION_STRATEGY = NormalizationStrategy.LOWERCASE

    # Define the offset for array indexing, starting from 1 instead of the default 0.
    INDEX_OFFSET = 1

    # Mapping for time formatting tokens, converting dialect-specific formats to Python-compatible ones.
    TIME_MAPPING = {
        "y": "%Y",  # Year as a four-digit number
        "Y": "%Y",  # Same as above
        "YYYY": "%Y",  # Four-digit year
        "yyyy": "%Y",  # Same as above
        "YY": "%y",  # Two-digit year
        "yy": "%y",  # Same as above
        "MMMM": "%B",  # Full month name
        "MMM": "%b",  # Abbreviated month name
        "MM": "%m",  # Two-digit month
        "M": "%-m",  # Single-digit month
        "dd": "%d",  # Two-digit day
        "d": "%-d",  # Single-digit day
        "HH": "%H",  # Two-digit hour (24-hour clock)
        "H": "%-H",  # Single-digit hour (24-hour clock)
        "hh": "%I",  # Two-digit hour (12-hour clock)
        "h": "%-I",  # Single-digit hour (12-hour clock)
        "mm": "%M",  # Two-digit minute
        "m": "%-M",  # Single-digit minute
        "ss": "%S",  # Two-digit second
        "s": "%-S",  # Single-digit second
        "a": "%p",  # AM/PM marker
        "EEEE": "%A",  # Full weekday name
        "EEE": "%a",  # Abbreviated weekday name
        "EE": "%a",  # Abbreviated weekday name
        "E": "%a",  # Abbreviated weekday name
        "D": "%-j",
        "DD": "%j",
    }

    # Time mapping specific to parsing functions. This maps time format tokens from E6 to standard Python time formats.
    TIME_MAPPING_FOR_PARSE_FUNCTIONS = {
        "%Y": "%Y",
        "%y": "%y",
        "%m": "%m",
        "%d": "%d",
        "%e": "%e",
        "%H": "%H",
        "%k": "%k",
        "%I": "%h",
        "%S": "%S",
        "%s": "%s",
        "%f": "%f",
        "%b": "%b",
        "%M": "%i",
        "%a": "%a",
        "%W": "%W",
        "%j": "%j",
        "%i": "%i",
        "%r": "%r",
        "%T": "%T",
        "%v": "%v",
        "%x": "%x",
        "%%": "%%",
    }

    # Mapping units to SQL-compatible representations.
    UNIT_PART_MAPPING = {
        "'milliseconds'": "MILLISECOND",
        "'millisecond'": "MILLISECOND",
        "'s'": "SECOND",
        "'sec'": "SECOND",
        "'secs'": "SECOND",
        "'seconds'": "SECOND",
        "'second'": "SECOND",
        "'m'": "MINUTE",
        "'min'": "MINUTE",
        "'mins'": "MINUTE",
        "'minutes'": "MINUTE",
        "'minute'": "MINUTE",
        "'h'": "HOUR",
        "'hr'": "HOUR",
        "'hrs'": "HOUR",
        "'hours'": "HOUR",
        "'hour'": "HOUR",
        "'days'": "DAY",
        "'d'": "DAY",
        "'day'": "DAY",
        "'mon'": "MONTH",
        "'mons'": "MONTH",
        "'months'": "MONTH",
        "'month'": "MONTH",
        "'y'": "YEAR",
        "'yrs'": "YEAR",
        "'yr'": "YEAR",
        "'years'": "YEAR",
        "'year'": "YEAR",
        "'w'": "WEEK",
        "'weeks'": "WEEK",
        "'week'": "WEEK",
        "'qtr'": "QUARTER",
        "'quarter'": "QUARTER",
    }

    def convert_format_time(
        self, expression: t.Optional[exp.Literal | exp.Expression]
    ) -> t.Optional[str]:
        """
        Converts a time format string from one dialect's representation to another using the TIME_MAPPING.

        Args:
            expression (Optional[exp.Literal, exp.Expression]): The expression containing the time format string.
                - If it's a Literal, the format string is directly accessible via `expression.this`.
                - If it's another Expression, the format string is accessed through the 'format' argument.

        Returns:
            Optional[str]: The converted time format string, or None if the format string is not found.
        """
        # Determine the format string based on the type of expression
        # TODO:: Need to understand what is this Literal and what is expression
        #  # Yes we require this. Cuz for some cases what happens is the format arg will be a literal node and can be accessed using expression.this.
        #  # But this is not the case for all. For some functions what happens is the format part comes as `format` arg but not as `this`, this is due to declarations of those functions in other dialects
        #  # So as to acknowledge both cases we need this if.
        if expression is None:
            return None
        if isinstance(expression, exp.Literal):
            # For Literal expressions, retrieve the format string directly
            format_str = expression.this
        else:
            # For other expressions, retrieve the 'format' argument
            format_expr = expression.args.get("format")
            # Attempt to get the name attribute; if not present, use the expression itself
            format_str = getattr(format_expr, "name", format_expr)

        # If no format string is found, return None
        if format_str is None:
            return None

        # Initialize the format string to be transformed
        transformed_format = format_str.replace("%%", "%")

        # Iterate over the TIME_MAPPING to replace source formats with target formats
        for source_format, target_format in self.TIME_MAPPING.items():
            transformed_format = transformed_format.replace(target_format, source_format)

        return transformed_format

    def quote_identifier(self, expression: E, identify: bool = False) -> E:
        """
        Ensures SQL identifiers are quoted if they conflict with reserved keywords or require explicit quoting.

        Args:
            expression (exp.Expression): The SQL expression to check and possibly quote.
            identify (bool): A flag to force quoting identifiers (default is False).

        Returns:
            exp.Expression: The modified expression with identifiers quoted if necessary.
        """

        # Check if the expression is an identifier and matches a reserved keyword.
        if (
            isinstance(expression, exp.Identifier)
            and expression.name.upper() in E6_KEYWORDS_TO_QUOTE
        ):
            # Mark the identifier as quoted.
            expression.set("quoted", True)

        # Return the potentially modified expression.
        return expression

    class Tokenizer(tokens.Tokenizer):
        """
        The Tokenizer class is responsible for breaking down SQL statements into tokens.
        It processes the input SQL string character by character, grouping sequences into tokens that represent
        distinct syntactical elements. This tokenization is the first step in parsing, enabling the parser to
        understand and analyze the structure of the SQL statement.

        For instance, given the SQL statement:
        SELECT c1, c2, MIN(c3) FROM table1 GROUP BY c1, c2

        The Tokenizer would produce a sequence of tokens, each categorized appropriately
        (e.g.,
            SELECT as a keyword,
            c1 as an identifier,
            , as a delimiter,
            MIN as a function,
        etc.
        ). This breakdown facilitates the subsequent parsing stages, where the syntactical structure and
        semantics of the SQL statement are analyzed.

        We have overridden the Tokenizer class to define how your dialect handles various elements like

            - quotes
            - identifiers
            - keywords
            - Other lexical elements
        """

        # Define the escape character for strings.
        STRING_ESCAPES = ["\\"]

        # Define delimiters for identifiers.
        IDENTIFIERS = ['"']

        # Define delimiters for string literals.
        QUOTES = ["'"]

        # Comment syntax supported in the E6 dialect.
        COMMENTS = ["--", "//", ("/*", "*/")]

        # TODO:: Why other dialects have this long list of keywords but we are only relying on the
        #        these reserved keywords
        #       What is the meaning of this?
        # Need to deep dive in this. These are keywords list supported by a dialect and their mapping to specific kinds of keywords.
        KEYWORDS = {
            **tokens.Tokenizer.KEYWORDS,
            # Add E6-specific keywords here, e.g., "MY_KEYWORD": TokenType.KEYWORD
        }

    class Parser(parser.Parser):
        """
        The Parser class interprets the sequence of tokens to build an abstract syntax tree (AST).
        Override the Parser class to handle any syntax peculiarities of your dialect:


        The Parser class in SQLGlot processes a sequence of tokens generated from a SQL statement to construct
        an Abstract Syntax Tree (AST). This tree-like structure represents the hierarchical syntactic
        organization of the SQL query, enabling systematic analysis and manipulation.

        Given the SQL query:
        SELECT c1, c2, MIN(c3) FROM table1 GROUP BY c1, c2

        The Parser interprets the tokens produced by the Tokenizer to build the corresponding AST.
        In this context, the AST would be structured as follows:
        """

        COLON_IS_VARIANT_EXTRACT = True

        # Define the set of data types that are supported for casting operations in the E6 dialect.

        SUPPORTED_CAST_TYPES = {
            "CHAR",
            "VARCHAR",
            "INT",
            "BIGINT",
            "BOOLEAN",
            "DATE",
            "FLOAT",
            "DOUBLE",
            "TIMESTAMP",
            "DECIMAL",
            "TIMESTAMP_TZ",
            "JSON",
            "VARBINARY",
        }

        def _parse_cast(self, strict: bool, safe: t.Optional[bool] = None) -> exp.Expression:
            """
            Overrides the base class's _parse_cast method to include validation
            against the SUPPORTED_CAST_TYPES set. If the target type is not supported,
            it raises an error.
            """
            cast_expression = super()._parse_cast(strict, safe)

            if isinstance(cast_expression, (exp.Cast, exp.TryCast)):
                target_type = cast_expression.to.this

                # Handle timestamp_tz as a special case
                if target_type == exp.DataType.Type.USERDEFINED:
                    # For user-defined types, check the kind in args
                    kind = cast_expression.to.args.get("kind")
                    if kind == "timestamp_tz":
                        # Allow timestamp_tz as a valid cast type
                        return cast_expression

                if target_type.name not in self.SUPPORTED_CAST_TYPES:
                    self.raise_error(f"Unsupported cast type: {target_type}")

            return cast_expression

        def _parse_position(self, haystack_first: bool = False) -> exp.StrPosition:
            args = self._parse_csv(self._parse_bitwise)

            if self._match(TokenType.IN):
                haystack = self._parse_bitwise()
                position = None

                # Check for `FROM` keyword and parse the starting position
                if self._match(TokenType.FROM):
                    position = self._parse_bitwise()

                return self.expression(
                    exp.StrPosition,
                    this=haystack,
                    substr=seq_get(args, 0),
                    position=position,
                )
            return super()._parse_position()

        FUNCTIONS = {
            **parser.Parser.FUNCTIONS,
            "UNBASE64": exp.FromBase64.from_arg_list,
            "APPROX_COUNT_DISTINCT": exp.ApproxDistinct.from_arg_list,
            # TODO:: Need to understand this funcitons
            # Have to refer the documentation
            "APPROX_QUANTILES": exp.ApproxQuantile.from_arg_list,
            "APPROX_PERCENTILE": exp.ApproxQuantile.from_arg_list,
            "ARBITRARY": exp.AnyValue.from_arg_list,
            "ARRAY_AGG": exp.ArrayAgg.from_arg_list,
            "ARRAY_CONCAT": exp.ArrayConcat.from_arg_list,
            "ARRAY_CONTAINS": exp.ArrayContains.from_arg_list,
            "ARRAY_JOIN": exp.ArrayToString.from_arg_list,
            "ARRAY_TO_STRING": exp.ArrayToString.from_arg_list,
            "ARRAY_SLICE": lambda args: exp.ArraySlice(
                this=seq_get(args, 0),
                from_index=seq_get(args, 1),
                length=seq_get(args, 2),
                is_index=True,
            ),
            "ARRAY_POSITION": lambda args: exp.ArrayPosition(
                this=seq_get(args, 1), expression=seq_get(args, 0)
            ),
            "BITWISE_NOT": lambda args: exp.BitwiseNot(this=seq_get(args, 0)),
            "BITWISE_OR": binary_from_function(exp.BitwiseOr),
            "BITWISE_XOR": binary_from_function(exp.BitwiseXor),
            "BITWISE_AND": binary_from_function(exp.BitwiseAnd),
            "CAST": _parse_cast,
            "CHARACTER_LENGTH": exp.Length.from_arg_list,
            "CHARINDEX": build_locate_strposition,
            "CHAR_LENGTH": exp.Length.from_arg_list,
            "COLLECT_LIST": exp.ArrayAgg.from_arg_list,
            "CONVERT_TIMEZONE": _build_convert_timezone,
            "CONTAINS_SUBSTR": exp.Contains.from_arg_list,
            "CURRENT_DATE": exp.CurrentDate.from_arg_list,
            "CURRENT_TIMESTAMP": exp.CurrentTimestamp.from_arg_list,
            "DATE": _build_date,
            "DATE_ADD": lambda args: exp.DateAdd(
                this=seq_get(args, 0) if len(args) == 2 else seq_get(args, 2),
                expression=seq_get(args, 1),
                unit=exp.Literal.string("DAY") if len(args) == 2 else seq_get(args, 0),
            ),
            "DATE_DIFF": build_datediff(exp.DateDiff),
            "DATEDIFF": build_datediff(exp.DateDiff),
            "DATEPART": lambda args: exp.Extract(
                this=seq_get(args, 0), expression=seq_get(args, 1)
            ),
            "DATE_TRUNC": date_trunc_to_time,
            "DATETIME": _build_datetime_for_DT,
            "DAYOFWEEKISO": exp.DayOfWeekIso.from_arg_list,
            "DAYS": exp.Day.from_arg_list,
            "ELEMENT_AT": lambda args: exp.Bracket(
                this=seq_get(args, 0), expressions=[seq_get(args, 1)], offset=1, safe=True
            ),
            "FILTER_ARRAY": _parse_filter_array,
            "FIRST_VALUE": exp.FirstValue.from_arg_list,
            "FORMAT_DATE": lambda args: exp.TimeToStr(
                this=seq_get(args, 0), format=seq_get(args, 1)
            ),
            "FORMAT_TIMESTAMP": lambda args: exp.TimeToStr(
                this=seq_get(args, 0), format=seq_get(args, 1)
            ),
            "FROM_UNIXTIME_WITHUNIT": _build_from_unixtime_withunit,
            "FROM_ISO8601_TIMESTAMP": exp.FromISO8601Timestamp.from_arg_list,
            "GREATEST": exp.Max.from_arg_list,
            "JSON_EXTRACT": parser.build_extract_json_with_path(exp.JSONExtractScalar),
            "JSON_VALUE": parser.build_extract_json_with_path(exp.JSONExtractScalar),
            "LAST_DAY": exp.LastDay.from_arg_list,
            "LAST_VALUE": exp.LastValue,
            "LEFT": _build_with_arg_as_text(exp.Left),
            "LEN": exp.Length.from_arg_list,
            "LENGTH": exp.Length.from_arg_list,
            "LEAST": exp.Min.from_arg_list,
            "LISTAGG": exp.GroupConcat.from_arg_list,
            "LOCATE": build_locate_strposition,
            "LOG": exp.Log.from_arg_list,
            "LTRIM": lambda args: _build_trim(args),
            "MAX_BY": exp.ArgMax.from_arg_list,
            "MD5": exp.MD5Digest.from_arg_list,
            "MOD": lambda args: parser.build_mod(args),
            "NOW": exp.CurrentTimestamp.from_arg_list,
            "NULLIF": exp.Nullif.from_arg_list,
            "NVL": lambda args: build_coalesce(args, is_nvl=True),
            "PARSE_DATE": _build_formatted_time_with_or_without_zone(exp.StrToDate, "E6"),
            "PARSE_DATETIME": _build_formatted_time_with_or_without_zone(exp.StrToTime, "E6"),
            "PARSE_TIMESTAMP": _build_formatted_time_with_or_without_zone(exp.StrToTime, "E6"),
            "POWER": exp.Pow.from_arg_list,
            "REGEXP_CONTAINS": exp.RegexpLike.from_arg_list,
            "REGEXP_COUNT": _build_regexp_count,
            "REGEXP_EXTRACT": exp.RegexpExtract.from_arg_list,
            "REGEXP_LIKE": exp.RegexpLike.from_arg_list,
            "REGEXP_REPLACE": exp.RegexpReplace.from_arg_list,
            "REPLACE": exp.RegexpReplace.from_arg_list,
            "ROUND": exp.Round.from_arg_list,
            "RIGHT": _build_with_arg_as_text(exp.Right),
            "RTRIM": lambda args: _build_trim(args, is_left=False),
            "SEQUENCE": exp.GenerateSeries.from_arg_list,
            "SHIFTRIGHT": binary_from_function(exp.BitwiseRightShift),
            "SHIFTLEFT": binary_from_function(exp.BitwiseLeftShift),
            "SIZE": exp.ArraySize.from_arg_list,
            "SPLIT": exp.Split.from_arg_list,
            # Function node for split_part is not there with equivalent functionality
            "SPLIT_PART": exp.SplitPart.from_arg_list,
            "STARTSWITH": exp.StartsWith.from_arg_list,
            "STARTS_WITH": exp.StartsWith.from_arg_list,
            "STDDEV": exp.Stddev.from_arg_list,
            "STDDEV_POP": exp.StddevPop.from_arg_list,
            "STRING_AGG": exp.GroupConcat.from_arg_list,
            "STRPOS": exp.StrPosition.from_arg_list,
            "SUBSTR": exp.Substring.from_arg_list,
            "TIMESTAMP": _build_timestamp,
            "TIMESTAMP_ADD": lambda args: exp.TimestampAdd(
                this=seq_get(args, 2), expression=seq_get(args, 1), unit=seq_get(args, 0)
            ),
            "TIMESTAMP_DIFF": lambda args: exp.TimestampDiff(
                this=seq_get(args, 2), expression=seq_get(args, 1), unit=seq_get(args, 0)
            ),
            "TO_CHAR": lambda args: exp.ToChar(
                this=seq_get(args, 0), format=E6().convert_format_time(expression=seq_get(args, 1))
            ),
            "TO_DATE": _parse_to_date,
            # "TO_DATE":  _build_datetime("TO_DATE", exp.DataType.Type.DATE),
            "TO_HEX": exp.Hex.from_arg_list,
            "TO_JSON": exp.JSONFormat.from_arg_list,
            "TO_TIMESTAMP": _build_datetime("TO_TIMESTAMP", exp.DataType.Type.TIMESTAMP),
            "TO_TIMESTAMP_NTZ": _build_datetime("TO_TIMESTAMP_NTZ", exp.DataType.Type.TIMESTAMP),
            "TO_UTF8": lambda args: exp.Encode(
                this=seq_get(args, 0), charset=exp.Literal.string("utf-8")
            ),
            "TO_UNIX_TIMESTAMP": _build_to_unix_timestamp,
            "TO_VARCHAR": lambda args: exp.ToChar(
                this=seq_get(args, 0), format=E6().convert_format_time(expression=seq_get(args, 1))
            ),
            "TRUNC": date_trunc_to_time,
            "TRIM": lambda self: self._parse_trim(),
            "TYPEOF": lambda args: exp.Typeof(this=seq_get(args, 0)),
            "UNNEST": lambda args: exp.Explode(this=seq_get(args, 0)),
            # TODO:: I have removed the _parse_unnest_sql, was it really required
            # It was added due to some requirements before but those were asked to remove afterwards so it should not matter now
            "WEEK": exp.Week.from_arg_list,
            "WEEKISO": exp.Week.from_arg_list,
            "WEEKOFYEAR": exp.WeekOfYear.from_arg_list,
            "YEAR": exp.Year.from_arg_list,
        }

        FUNCTION_PARSERS = {
            **parser.Parser.FUNCTION_PARSERS,
            "NAMED_STRUCT": lambda self: self._parse_json_object(),
            "OBJECT_CONSTRUCT": lambda self: self._parse_json_object(),
        }

        NO_PAREN_FUNCTIONS = parser.Parser.NO_PAREN_FUNCTIONS.copy()
        NO_PAREN_FUNCTIONS.pop(TokenType.CURRENT_USER)
        NO_PAREN_FUNCTIONS.pop(TokenType.CURRENT_TIME)

        def _parse_pivot_aggregation(self) -> t.Optional[exp.Expression]:
            # Spark 3+ and Databricks support non aggregate functions in PIVOT too, e.g
            # PIVOT (..., 'foo' AS bar FOR col_to_pivot IN (...))
            aggregate_expr = self._parse_function() or self._parse_disjunction()
            return self._parse_alias(aggregate_expr)

    class Generator(generator.Generator):
        """
        The Generator class is responsible for converting an abstract syntax tree (AST) back into a SQL string
        that adheres to a specific dialect’s syntax. When creating a custom dialect, you can override the Generator
        class to define how various expressions and data types should be formatted in your dialect.
        """

        EXTRACT_ALLOWS_QUOTES = False
        JSON_KEY_VALUE_PAIR_SEP = ","
        NVL2_SUPPORTED = True
        LAST_DAY_SUPPORTS_DATE_PART = False
        INTERVAL_ALLOWS_PLURAL_FORM = False
        TIME_PART_SINGULARS = {
            **generator.Generator.TIME_PART_SINGULARS,
            "MILLISECONDS": "MILLISECOND",
        }
        # Match the E6 planner's single-unit qualifiers for dynamic interval amounts.
        BARE_EXPRESSION_INTERVAL_UNITS = frozenset(
            ("YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND", "MILLISECOND")
        )
        NULL_ORDERING_SUPPORTED = True
        SUPPORTS_TABLE_ALIAS_COLUMNS = True
        SUPPORTS_MEDIAN = False

        CAST_SUPPORTED_TYPE_MAPPING = {
            exp.DataType.Type.NCHAR: "CHAR",
            exp.DataType.Type.VARCHAR: "VARCHAR",
            exp.DataType.Type.INT: "INT",
            exp.DataType.Type.TINYINT: "INT",
            exp.DataType.Type.SMALLINT: "INT",
            exp.DataType.Type.MEDIUMINT: "INT",
            exp.DataType.Type.BIGINT: "BIGINT",
            exp.DataType.Type.BOOLEAN: "BOOLEAN",
            exp.DataType.Type.DATE: "DATE",
            exp.DataType.Type.DATE32: "DATE",
            exp.DataType.Type.FLOAT: "FLOAT",
            exp.DataType.Type.DOUBLE: "DOUBLE",
            exp.DataType.Type.TIMESTAMP: "TIMESTAMP",
            exp.DataType.Type.TIMESTAMPTZ: "TIMESTAMP",
            exp.DataType.Type.TIMESTAMPNTZ: "TIMESTAMP",
            exp.DataType.Type.TEXT: "VARCHAR",
            exp.DataType.Type.TINYTEXT: "VARCHAR",
            exp.DataType.Type.MEDIUMTEXT: "VARCHAR",
            exp.DataType.Type.DECIMAL: "DECIMAL",
            exp.DataType.Type.JSON: "JSON",
            exp.DataType.Type.VARBINARY: "VARBINARY",
        }

        # Opt-in e6 reserved-keyword identifier quoting, folded into generation. Off by default
        # so plain e6 generation is unchanged; the converter turns it on per call via
        # ``.sql(..., quote_reserved_keywords=True)`` to replace the separate quote_identifiers walk.
        quote_reserved_keywords = False

        def __init__(self, *args, quote_reserved_keywords: bool = False, **kwargs) -> None:
            super().__init__(*args, **kwargs)
            self.quote_reserved_keywords = quote_reserved_keywords

        def identifier_sql(self, expression: exp.Identifier) -> str:
            if self.quote_reserved_keywords:
                # Same rule the quote_identifiers optimizer pass applied, now at emit time.
                self.dialect.quote_identifier(expression)
            return super().identifier_sql(expression)

        # TODO:: Adithya, why there was need to override this method.
        # So what was happening was this method will get called internally while .transpile is called. They have written this method with respect to other dialects.
        # But whenever we pass a normal query, by default parts like `NULLS LAST` etc were getting by defaults in order by clause which will differs the sequence of results displayed in original dialect and ours.
        # In order to tackle that, I overridden that so as to maintain structure of sqlglot with out altering original methods

        def escape_str(self, text: str, escape_backslash: bool = True) -> str:
            """
            Override to skip re-escaping single quotes when FIX_QUOTE_ESCAPES
            is enabled, while still handling backslash escaping.

            The Databricks parser's _parse_primary merges adjacent single-quoted
            string tokens (caused by '' escape patterns like ROCKIN'' or d'''')
            into a single Literal with '' already in the text. We skip the
            quote escaping step so '' passes through unchanged, but still
            process ESCAPED_SEQUENCES for backslash handling (e.g. \\ -> \\\\).

            When FIX_QUOTE_ESCAPES is not enabled, falls back to base behavior.
            """
            if os.getenv("FIX_QUOTE_ESCAPES", "False").lower() == "true":
                if "''" not in text:
                    return super().escape_str(text, escape_backslash)
                if self.dialect.ESCAPED_SEQUENCES:
                    to_escaped = self.dialect.ESCAPED_SEQUENCES
                    text = "".join(
                        to_escaped.get(ch, ch) if escape_backslash or ch != "\\" else ch
                        for ch in text
                    )
                return self._replace_line_breaks(text)
            return super().escape_str(text, escape_backslash)

        def literal_sql(self, expression: exp.Literal) -> str:
            # (SAMSUNG_TABLEAU_DASHBOARD, SUBQUERY_TREE or SUBQUERY_TREE_MULTIDIALECT) +
            # STRIP_STRING_NEWLINES: drop line feeds from every string literal (e.g. a Tableau
            # parameter value pasted with a trailing newline).
            if (
                expression.is_string
                and any(
                    os.getenv(flag, "false").lower() == "true"
                    for flag in (
                        "SAMSUNG_TABLEAU_DASHBOARD",
                        "SUBQUERY_TREE",
                        "SUBQUERY_TREE_MULTIDIALECT",
                    )
                )
                and os.getenv("STRIP_STRING_NEWLINES", "false").lower() == "true"
            ):
                expression = exp.Literal.string(expression.this.replace("\n", ""))
            return super().literal_sql(expression)

        def pad_comment(self, comment: str) -> str:
            comment = comment.replace("/*", "/ *").replace("*/", "* /")
            comment = " " + comment if comment[0].strip() else comment
            comment = comment + " " if comment[-1].strip() else comment
            return comment

        def indent(
            self,
            sql: str,
            level: int = 0,
            pad: t.Optional[int] = None,
            skip_first: bool = False,
            skip_last: bool = False,
        ) -> str:
            """
            Override indent to not add indentation inside quoted identifiers.
            This ensures multi-line aliases remain consistent between definitions and references.
            Handles both backtick (`) and double-quote (") quoted identifiers.
            """
            if not self.pretty or not sql:
                return sql

            pad = self.pad if pad is None else pad
            indent_str = " " * (level * self._indent + pad)

            if "\n" not in sql:
                return sql if skip_first or skip_last else indent_str + sql

            # No line toggles the quote state, so indent every line in one pass (same output).
            if not _has_odd_quote_line(sql):
                last = sql.rfind("\n") if skip_last else len(sql)
                if last == -1:
                    return sql
                head = sql[:last].replace("\n", "\n" + indent_str)
                return (head if skip_first else indent_str + head) + sql[last:]

            result = []
            in_quote = False
            lines = sql.split("\n")

            for i, line in enumerate(lines):
                # Determine if we should add indentation to this line.
                # Don't add if we're inside a quoted identifier.
                should_indent = not in_quote

                # Respect skip_first and skip_last.
                if (skip_first and i == 0) or (skip_last and i == len(lines) - 1):
                    should_indent = False

                # Add line with or without indentation.
                if should_indent:
                    result.append(indent_str + line)
                else:
                    result.append(line)

                # Update quote state: count quotes (backticks and double-quotes) in this line.
                # We need to track them separately since they're different quote types.
                # For simplicity, we count unescaped quotes that could contain identifiers.
                backticks_in_line = line.count("`")
                double_quotes_in_line = line.count('"')

                # Odd number of either quote type toggles the state.
                if backticks_in_line % 2 == 1 or double_quotes_in_line % 2 == 1:
                    in_quote = not in_quote

            return "\n".join(result)

        def alias_sql(self, expression: exp.Alias) -> str:
            """
            Override to handle reserved keyword aliases specially.
            If the alias is a reserved keyword, output it quoted without AS.
            """
            alias = expression.args.get("alias")

            # Check if alias is a reserved keyword (case-insensitive)
            if alias and isinstance(alias, exp.Identifier):
                if alias.this.lower() in self.RESERVED_DATATYPE_KEYWORDS:
                    # Mark as quoted and output without AS keyword
                    alias.set("quoted", True)

                    return f"{self.sql(expression, 'this')} {alias}"

            # Otherwise, use default behavior (with AS)
            return super().alias_sql(expression)

        def ordered_sql(self, expression: exp.Ordered) -> str:
            """
            Generate the SQL string for an ORDER BY clause in the E6 dialect.

            This method simplifies the ORDER BY clause by omitting any handling for NULL ordering,
            as the E6 dialect does not support explicit NULLS FIRST or NULLS LAST directives.

            Args:
                expression (exp.Ordered): The expression containing the column or expression to order by,
                                          along with sorting direction and null ordering preferences.

            Returns:
                str: The SQL string representing the ORDER BY clause.
            """
            is_desc = expression.args.get("desc")
            # Determine the sorting direction based on the 'desc' argument
            if is_desc is True:
                sort_order = " DESC"
            elif is_desc is False:
                sort_order = " ASC"
            else:
                sort_order = ""

            # Generate the SQL for the main expression to be ordered
            main_expression = self.sql(expression, "this")
            # TODO:: What is the significant of `this` parameter here
            # `this` is the whole sql part from select node that order by is part of

            # Initialize null ordering as an empty string
            nulls_sort_change = ""

            # Emit NULLS FIRST/LAST when there is an explicit ASC/DESC direction (existing
            # behavior, preserved) OR when the source explicitly wrote a NULLS clause. The
            # latter keeps e.g. `ORDER BY 1 NULLS LAST` (no direction), which was previously
            # dropped, while a bare `ORDER BY 1` still emits nothing.
            if self.NULL_ORDERING_SUPPORTED and (
                is_desc is not None or expression.meta.get("explicitly_null_ordered")
            ):
                nulls_first = expression.args.get("nulls_first")
                if nulls_first is True:
                    nulls_sort_change = " NULLS FIRST"
                elif nulls_first is False:
                    nulls_sort_change = " NULLS LAST"
                # If nulls_first is None, we generate nothing, respecting the source.

            return f"{main_expression}{sort_order}{nulls_sort_change}"

        def convert_format_time(self, expression, **kwargs):
            """
            Transforms a time format string from one convention to another using the TIME_MAPPING dictionary.

            Args:
                expression (exp.Expression): The expression containing the time format string.

            Returns:
                str: The transformed time format string, or None if no format string is found.
            """
            # Check if the expression is a literal value
            # TODO:: Is this `if` condition extra, do we really require it
            # Yes we require this. Cuz for some cases what happens is the format arg will be a literal node and can be accessed using expression.this.
            # But this is not the case for all. For some functions what happens is the format part comes as `format` arg but not as `this`, this is due to declarations of those functions in other dialects
            # So as to acknowledge both cases we need this if.
            if isinstance(expression, exp.Literal):
                # Directly use the literal value as the format string
                format_str = expression.this
            else:
                # Attempt to retrieve the 'format' argument from the expression
                format_expr = expression.args.get("format")
                # Use the 'name' attribute of the format expression if it exists; otherwise, use the expression itself
                format_str = getattr(format_expr, "name", format_expr)

            # If no format string is found, return None
            if format_str is None:
                return None

            # Initialize the format string to be transformed
            format_string = format_str.replace("%%", "%")

            # Iterate over the TIME_MAPPING dictionary to replace each value with its corresponding key
            for key, value in E6().TIME_MAPPING.items():
                format_string = format_string.replace(value, key)

            # Return the transformed format string
            return format_string

        def cast_sql(self, expression: exp.Cast, safe_prefix: t.Optional[str] = None) -> str:
            """
            Generates the SQL string for a CAST operation in the E6 dialect.

            Delegates to the base generator's cast_sql which uses datatype_sql to properly
            handle type mappings (via TYPE_MAPPING) and preserve precision/scale for types
            like DECIMAL(10, 2), VARCHAR(255), etc.

            Args:
                expression (exp.Cast): The CAST expression containing the value and target type.
                safe_prefix (Optional[str]): An optional prefix for safe casting (not used here).

            Returns:
                str: The SQL string for the CAST operation.
            """
            # E6 has no JSONB type, so a Postgres ::jsonb cast (CAST(x AS JSONB), and the
            # TryCast that routes here) has no target to cast to -- drop it and emit the
            # operand. The underlying value (typically a Databricks MAP) is read directly.
            if (
                HYBRID_MULTIDIALECT
                and self.from_dialect == "postgres"
                and expression.is_type(exp.DataType.Type.JSONB)
            ):
                return self.sql(expression.this)

            # Check for ::INTERVAL pattern first
            if expression.to.this == exp.DataType.Type.INTERVAL:
                return self.double_colon_interval_sql(expression)

            # A CAST over Snowflake variant colon navigation keeps the ::TYPE postfix
            # form, e.g. PARSE_JSON(c):[0]:id::VARCHAR (not CAST(... AS VARCHAR)).
            if self.from_dialect == "snowflake" and _is_variant_colon_extract(expression.this):
                return f"{self.sql(expression.this)}::{self.sql(expression.to)}"

            # Delegate to base generator's cast_sql which properly uses datatype_sql
            # to handle type mappings and preserve precision/scale
            return super().cast_sql(expression, safe_prefix=safe_prefix)

        def coalesce_sql(self, expression: exp.Coalesce) -> str:
            func_name = "NVL" if expression.args.get("is_nvl") else "COALESCE"
            return rename_func(func_name)(self, expression)

        def in_sql(self, expression: exp.In) -> str:
            expressions = expression.expressions
            if len(expressions) != 1:
                return super().in_sql(expression)

            # Check if the single expression contains a range pattern
            expr_str = self.sql(expressions[0])

            # Use case-insensitive matching with proper boundaries
            import re

            match = re.match(r"(.+?)\s+to\s+(.+)", expr_str, re.IGNORECASE)

            if match:
                date1 = match.group(1).strip().strip("'")
                date2 = match.group(2).strip().strip("'")
                # Use exp.Between to generate proper BETWEEN SQL
                between_expr = exp.Between(
                    this=expression.this,
                    low=exp.Literal.string(date1),
                    high=exp.Literal.string(date2),
                )
                return self.sql(between_expr)

            # Fallback to standard IN behavior
            return super().in_sql(expression)

        def interval_sql(self, expression: exp.Interval) -> str:
            """
            Generate an SQL INTERVAL expression from the given Interval object.

            This function constructs a string representing an SQL INTERVAL based on
            the provided `expression`. If both `expression.this` (the value) and
            `expression.unit` (the unit of time) are present, it returns a string
            formatted as 'INTERVAL {value} {unit}'. If either is missing, it returns
            an empty string.

            Parameters:
            expression (exp.Interval): An object containing the interval value and unit.

            Returns:
            str: A string representing the SQL INTERVAL or an empty string if the
                 necessary components are missing.

            Example:
            >>> expr = exp.Interval(this=exp.Literal(5), unit=exp.Literal('DAY'))
            >>> generator = Generator()
            >>> generator.interval_sql(expr)
            "INTERVAL '5 DAY'"
            """
            # TODO:: Ask Adithya, how he has guessed about this `.this` & `.unit`
            # While you debug anything, you can see the tree like structures there and see what are our candidates to fetch and do manipulations
            # You can use evaluate exression also there to verfy what we want

            # Handle IntervalSpan (e.g. INTERVAL '2-11' YEAR TO MONTH, INTERVAL '5:30:45' HOUR TO SECOND)
            if isinstance(expression.unit, exp.IntervalSpan):
                value = expression.this.name
                first_unit = expression.unit.this.name.upper()
                second_unit = expression.unit.expression.name.upper()

                # Expand the span into all intermediate units
                # e.g. HOUR TO SECOND → [HOUR, MINUTE, SECOND]
                all_units = ["YEAR", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE", "SECOND"]
                start = all_units.index(first_unit)
                end = all_units.index(second_unit)
                span_units = all_units[start : end + 1]

                # Split value: '-' for date spans (YEAR-MONTH), ':' for time spans (HH:MM:SS)
                if "-" in value:
                    parts = value.split("-")
                elif ":" in value:
                    parts = value.split(":")
                else:
                    parts = [value]

                # Pad with '0' if fewer parts than span units
                while len(parts) < len(span_units):
                    parts.append("0")

                # Wrap each part as exp.Var (outputs raw SQL without quoting)
                interval_vars = []
                for i, unit in enumerate(span_units):
                    interval_vars.append(exp.Var(this=f"INTERVAL '{parts[i].strip()}' {unit}"))

                # Chain with exp.Add: A + B + C → Add(Add(A, B), C)
                result_expr: exp.Expression = interval_vars[0]
                for interval in interval_vars[1:]:
                    result_expr = exp.Add(this=result_expr, expression=interval)

                return self.sql(result_expr)

            # Check if both 'this' (value) and 'unit' are present in the expression
            if expression.this and expression.unit:
                unit = expression.unit.name

                # Convert plural forms to singular if not allowed
                if not self.INTERVAL_ALLOWS_PLURAL_FORM:
                    unit = self.TIME_PART_SINGULARS.get(unit, unit)

                # For literal values, use INTERVAL 'value UNIT' format.
                if isinstance(expression.this, exp.Literal):
                    value = expression.this.name
                    interval_str = f"INTERVAL '{value} {unit}'"
                else:
                    # For column references, ensure they are quoted
                    value_expr = expression.this
                    if isinstance(value_expr, exp.Column):
                        value_expr.this.set("quoted", True)
                    value_sql = self.sql(value_expr)
                    if unit.upper() in self.BARE_EXPRESSION_INTERVAL_UNITS:
                        # The planner requires parentheses around compound dynamic amounts.
                        if not isinstance(value_expr, (exp.Column, exp.Paren)):
                            value_sql = f"({value_sql})"
                        interval_str = f"INTERVAL {value_sql} {unit}"
                    else:
                        # Preserve existing output for units the planner does not yet accept bare.
                        interval_str = f"INTERVAL {value_sql} '{unit}'"
                return interval_str
            elif expression.this and not expression.unit:
                # Handle compound intervals like '5 minutes 30 seconds'
                value = (
                    expression.this.name
                    if hasattr(expression.this, "name")
                    else str(expression.this)
                )

                # Parse compound interval and convert to E6 format
                import re

                # Pattern to match number-unit pairs in the compound interval
                pattern = (
                    r"(\d+)\s*(year|month|week|day|hour|minute|second|microsecond|millisecond)s?"
                )
                matches = re.findall(pattern, value.lower())

                if matches:
                    # Convert compound interval to sum of individual intervals
                    interval_parts = []
                    for num, unit in matches:
                        # Convert plural to singular if needed
                        if not self.INTERVAL_ALLOWS_PLURAL_FORM:
                            unit = self.TIME_PART_SINGULARS.get(unit.upper() + "S", unit.upper())
                        else:
                            unit = unit.upper()
                        interval_parts.append(f"INTERVAL '{num} {unit}'")

                    # Join with + operator
                    if len(interval_parts) > 1:
                        return " + ".join(interval_parts)
                    elif len(interval_parts) == 1:
                        return interval_parts[0]

                # If no pattern matches, return as-is with quotes
                return f"INTERVAL '{value}'"
            else:
                # Return an empty string if either 'this' or 'unit' is missing
                return f"INTERVAL {expression.this if expression.this else ''} {expression.unit if expression.unit else ''}"

        # Need to look at the problem here regarding double casts appearing
        def _last_day_sql(self: E6.Generator, expression: exp.LastDay) -> str:
            # date_expr = self.sql(expression,"this")
            date_expr = expression.args.get("this")
            date_expr = date_expr
            if isinstance(date_expr, exp.Literal):
                date_expr = f"CAST({date_expr} AS DATE)"
            unit = expression.args.get("unit")
            if unit:
                return self.func("LAST_DAY", date_expr, unit)
            return self.func("LAST_DAY", date_expr)

        # Mapping from day-of-week abbreviations/names to DAYOFWEEK index (1=Sunday .. 7=Saturday)
        _DAY_OF_WEEK_INDEX: t.ClassVar[t.Dict[str, int]] = {
            "SU": 1,
            "SUN": 1,
            "SUNDAY": 1,
            "MO": 2,
            "MON": 2,
            "MONDAY": 2,
            "TU": 3,
            "TUE": 3,
            "TUESDAY": 3,
            "WE": 4,
            "WED": 4,
            "WEDNESDAY": 4,
            "TH": 5,
            "THU": 5,
            "THURSDAY": 5,
            "FR": 6,
            "FRI": 6,
            "FRIDAY": 6,
            "SA": 7,
            "SAT": 7,
            "SATURDAY": 7,
        }

        def _next_day_sql(self: E6.Generator, expression: exp.NextDay) -> str:
            date_expr = expression.this
            day_expr = expression.expression

            # The native executor implements Databricks NEXT_DAY, including a non-literal day.
            if (
                os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
                and self.from_dialect == "databricks"
            ):
                return self.func("NEXT_DAY", date_expr, day_expr)

            # If the day-of-week argument is a string literal, resolve it to an integer index
            if isinstance(day_expr, exp.Literal) and day_expr.is_string:
                day_name = day_expr.this.upper()
                target_index = self._DAY_OF_WEEK_INDEX.get(day_name)
                if target_index is not None:
                    # CAST(DATE_ADD(expr, (target_day_index - DAYOFWEEK(expr) + 6) % 7 + 1) AS DATE)
                    # The +6 (instead of +7) combined with +1 ensures that if expr
                    # is already the target day, we skip to the next week (7 days).
                    date_add = exp.Anonymous(
                        this="DATE_ADD",
                        expressions=[
                            date_expr,
                            exp.Add(
                                this=exp.Mod(
                                    this=exp.Paren(
                                        this=exp.Add(
                                            this=exp.Sub(
                                                this=exp.Literal.number(target_index),
                                                expression=exp.Anonymous(
                                                    this="DAYOFWEEK", expressions=[date_expr.copy()]
                                                ),
                                            ),
                                            expression=exp.Literal.number(6),
                                        )
                                    ),
                                    expression=exp.Literal.number(7),
                                ),
                                expression=exp.Literal.number(1),
                            ),
                        ],
                    )
                    return self.sql(
                        exp.Cast(this=date_add, to=exp.DataType(this=exp.DataType.Type.DATE))
                    )

            raise ValueError(f"NEXT_DAY: unsupported day-of-week: {self.sql(day_expr)}")

        def extract_sql(self: E6.Generator, expression: exp.Extract | exp.DayOfYear) -> str:
            unit = expression.this.name
            unit_mapped = E6.UNIT_PART_MAPPING.get(f"'{unit.lower()}'", unit)
            date_expr = (
                expression.expression if isinstance(expression, exp.Extract) else expression.this
            )

            if isinstance(expression, exp.DayOfYear):
                unit_mapped = "DOY"
                if isinstance(
                    date_expr, (exp.TsOrDsToDate, exp.TsOrDsToTimestamp, exp.TsOrDsToTime)
                ):
                    date_expr = exp.Cast(this=date_expr.this, to=exp.DataType(this="TIMESTAMP"))
                expression_sql = self.sql(date_expr)
            if isinstance(expression, exp.Extract):
                # For regular Extract operations, cast string literals and columns to TIMESTAMP for robust E6 syntax
                if (isinstance(date_expr, exp.Literal) and date_expr.is_string) or isinstance(
                    date_expr, exp.Column
                ):
                    date_expr = exp.Cast(this=date_expr, to=exp.DataType(this="DATE"))
                expression_sql = self.sql(date_expr)

            extract_str = f"EXTRACT({unit_mapped} FROM {expression_sql})"
            return extract_str

        def extract(self: E6.Generator, expression: exp.Extract | exp.DayOfYear) -> str:
            unit = expression.this.name
            unit_mapped = E6.UNIT_PART_MAPPING.get(f"'{unit.lower()}'", unit)
            date_expr = (
                expression.expression if isinstance(expression, exp.Extract) else expression.this
            )

            # Postgres AGE() rewrite: DATE_PART(unit, AGE(a, b))
            # AGE(a, b) returns an interval with year/month/day components.
            # e6 does not support AGE(), so we rewrite using TIMESTAMP_DIFF
            # with a day-boundary correction:
            #   corrected_months = TIMESTAMP_DIFF(a, b, 'MONTH') - IFF(DAYS(a) < DAYS(b), 1, 0)
            #   DATE_PART('year',  AGE(a,b)) -> FLOOR(corrected_months / 12)
            #   DATE_PART('month', AGE(a,b)) -> MOD(corrected_months, 12)
            if (
                isinstance(expression, exp.Extract)
                and isinstance(date_expr, exp.Anonymous)
                and date_expr.this.upper() == "AGE"
                and len(date_expr.expressions) == 2
            ):
                arg_a = self.sql(date_expr.expressions[0])
                arg_b = self.sql(date_expr.expressions[1])
                corrected = (
                    f"TIMESTAMP_DIFF({arg_a}, {arg_b}, 'MONTH')"
                    f" - IFF(DAYS({arg_a}) < DAYS({arg_b}), 1, 0)"
                )
                unit_lower = unit.lower()
                if unit_lower == "year":
                    return f"FLOOR(({corrected}) / 12)"
                if unit_lower == "month":
                    return f"MOD(({corrected}), 12)"

            if isinstance(expression, exp.Extract):
                expression_sql = self.sql(date_expr)

            extract_str = f"EXTRACT({unit_mapped} FROM {expression_sql})"
            return extract_str

        def filter_array_sql(self: E6.Generator, expression: exp.ArrayFilter) -> str:
            cond = expression.expression
            if isinstance(cond, exp.Lambda):
                aliases = cond.expressions
                cond = cond.this
            elif isinstance(cond, exp.Predicate):
                aliases = [exp.Identifier(this="_u")]
                cond = cond
            else:
                self.unsupported("Unsupported filter condition")
                return ""

            # Check for aggregate functions
            if any(isinstance(node, exp.AggFunc) for node in cond.find_all(exp.Expression)):
                raise ValueError(
                    "array filter's Lambda expression are not supported with aggregate functions"
                )
                return ""

            if len(aliases) == 1:
                aliases_str = aliases[0]
            else:
                aliases_str = ", ".join(self.sql(alias) for alias in aliases)
                aliases_str = f"({aliases_str})"
            lambda_expr = f"{aliases_str} -> {self.sql(cond)}"
            return f"FILTER_ARRAY({self.sql(expression.this)}, {lambda_expr})"

        def explode_sql(self, expression: exp.Explode) -> str:
            # Extract array expressions
            array_expr = expression.args.get("expressions")
            if expression.this:
                return self.func("EXPLODE", expression.this)

            # Format array expressions to SQL
            if isinstance(array_expr, list):
                array_expr_sql = ", ".join(self.sql(arg) for arg in array_expr)
            else:
                array_expr_sql = self.sql(array_expr)

            # Process the alias
            alias = self.sql(expression, "alias")

            # Handle the columns for alias arguments (e.g., t(x))
            alias_args = expression.args.get("alias")
            alias_columns = ""

            if alias_args and alias_args.args.get("columns"):
                # Extract the columns for alias arguments
                alias_columns_list = [self.sql(col) for col in alias_args.args["columns"]]
                alias_columns = f"({', '.join(alias_columns_list)})"

            # Construct the alias string
            alias_sql = f" AS {alias}{alias_columns}" if alias else ""

            # Generate the final SQL
            return f"EXPLODE({array_expr_sql}){alias_sql}"

        def exists_sql(self, expression: exp.Exists) -> str:
            """
            Handle EXISTS expression for E6.

            Databricks has two uses of EXISTS:
            1. Higher-order function: exists(array, lambda) - checks if any element satisfies condition
            2. Subquery predicate: EXISTS(SELECT ...) - tests for existence of rows

            For E6:
            - Function form (with lambda): Quote as "EXISTS"(array, lambda)
            - Subquery form (no lambda): Keep as EXISTS(subquery)
            - Special case: EXISTS (SELECT 1 WHERE condition) without FROM -> simplify to just condition
            """
            # Check if this is the higher-order function form (has a lambda expression)
            if expression.expression:
                # Function form: exists(array, lambda) -> "EXISTS"(array, lambda)
                return f'"EXISTS"({self.sql(expression.this)}, {self.sql(expression.expression)})'

            # Check if simplification is enabled via environment variable
            simplify_exists = os.getenv("SIMPLIFY_EXISTS_WITHOUT_FROM", "false").lower() == "true"

            if simplify_exists:
                # Check for the pattern: EXISTS (SELECT ... WHERE condition) without FROM
                subquery = expression.this
                if isinstance(subquery, exp.Select):
                    where = subquery.args.get("where")
                    from_clause = subquery.args.get("from")

                    # If SELECT ... WHERE condition (no FROM clause), simplify to just condition
                    if where and not from_clause:
                        return self.sql(where.this)

            # Subquery form: EXISTS(subquery) -> EXISTS(subquery)
            return f"EXISTS {self.wrap(expression)}"

        def parsejson_sql(self, expression: exp.ParseJSON) -> str:
            # Snowflake TRY_PARSE_JSON is represented as ParseJSON(safe=True); keep
            # the TRY_ variant instead of collapsing it to PARSE_JSON (mirrors the
            # Snowflake generator). Non-safe ParseJSON falls back to the default.
            if expression.args.get("safe"):
                return self.func("TRY_PARSE_JSON", expression.this, expression.expression)
            return super().parsejson_sql(expression)

        def _flatten_passthrough_sql(self, explode: exp.Explode) -> str:
            """
            Render a Snowflake FLATTEN(...) call without converting it, so the E6
            planner can expand it natively.

            The FLATTEN call is rebuilt from the Explode node (rather than delegating
            to the Snowflake generator) so the arguments -- e.g. variant access inside
            ``input => ...`` -- still get E6-specific rendering.
            """
            args = [self.sql(explode, "this")]
            args.extend(self.sql(arg) for arg in explode.args.get("expressions") or [])
            return f"FLATTEN({', '.join(arg for arg in args if arg)})"

        def tablefromrows_sql(self, expression: exp.TableFromRows) -> str:
            """
            Pass Snowflake's TABLE(FLATTEN(...)) through as TABLE(FLATTEN(...)) so the
            E6 planner expands it natively, instead of converting it to UNNEST.
            """
            inner = expression.this

            if self.from_dialect == "snowflake" and isinstance(inner, exp.Explode):
                alias = self.sql(expression, "alias")
                alias_sql = f" AS {alias}" if alias else ""
                return f"TABLE({self._flatten_passthrough_sql(inner)}){alias_sql}"

            # Default behavior for other cases
            return super().tablefromrows_sql(expression)

        def format_date_sql(self: E6.Generator, expression: exp.TimeToStr) -> str:
            date_expr = expression.this

            # On native executor, map DATE_FORMAT as-is (native implements DATE_FORMAT,
            # not the FORMAT_DATE/FORMAT_TIMESTAMP pair). On java executor (default),
            # keep the existing FORMAT_DATE/FORMAT_TIMESTAMP split. Argument order is
            # unchanged in both cases; only the function name differs.
            is_native = os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"

            # On the native executor, preserve the source format string verbatim for
            # Databricks queries: native uses Java SimpleDateFormat (same as Databricks),
            # so reconstruct the original Databricks tokens instead of running the lossy
            # e6 conversion (which rewrites e.g. ``yyyy`` -> ``y`` and round-trips the
            # ``a`` AM/PM token through strftime ``%p``). Non-Databricks sources
            # (Snowflake, Presto, ...) use different format tokens, so those keep the
            # e6 conversion.
            fmt_node = expression.args.get("format")
            if is_native and self.from_dialect == "databricks" and fmt_node is not None:
                from sqlglot.dialects.databricks import Databricks
                from sqlglot.time import format_time

                format_expr = format_time(
                    fmt_node.name, Databricks.INVERSE_TIME_MAPPING, Databricks.INVERSE_TIME_TRIE
                )
            else:
                format_expr = self.convert_format_time(expression)
            # Both branches return Optional[str]; coalesce so the quoting and token
            # membership check below always operate on a str.
            format_expr = format_expr or ""
            format_expr_quoted = f"'{format_expr}'"

            time_format_tokens = {"h", "hh", "s", "ss", "H", "HH", "m", "mm", "S", "SS"}
            requires_timestamp = any(token in format_expr for token in time_format_tokens)

            func_name = (
                "DATE_FORMAT"
                if is_native
                else ("FORMAT_TIMESTAMP" if requires_timestamp else "FORMAT_DATE")
            )

            if (
                isinstance(date_expr, exp.CurrentDate)
                or isinstance(date_expr, exp.CurrentTimestamp)
                or isinstance(date_expr, exp.TsOrDsToDate)
            ):
                return self.func(
                    func_name,
                    date_expr,
                    format_expr_quoted,
                )
            if isinstance(date_expr, exp.Cast) and not (
                date_expr.to.this.name == "TIMESTAMP" or date_expr.to.this.name == "DATE"
            ):
                date_expr = f"CAST({date_expr} AS DATE)"
            return self.func(
                func_name,
                date_expr,
                format_expr_quoted,
            )

        def struct_sql(self, expression: exp.Struct) -> str:
            # Drop the default names the Databricks parser adds (col<n>, or the column's own
            # name) so STRUCT goes to the planner as written
            args = [
                e.expression
                if isinstance(e, exp.PropertyEQ)
                and e.name
                == (e.expression.name if isinstance(e.expression, exp.Column) else f"col{i + 1}")
                else e
                for i, e in enumerate(expression.expressions)
            ]
            return super().struct_sql(exp.Struct(expressions=args))

        def neq_sql(self, expression: exp.NEQ) -> str:
            return self.binary(expression, expression.meta.get("neq_op", "!="))

        def tochar_sql(self, expression: exp.ToChar) -> str:
            date_expr = expression.this
            if len(expression.args) < 2:
                return self.func("TO_CHAR", expression.this)
            if (
                isinstance(date_expr, exp.Cast) and not (date_expr.to.this.name == "TIMESTAMP")
            ) or (
                not isinstance(date_expr, exp.Cast)
                and not exp.DataType.is_type(date_expr, exp.DataType.Type.DATE)
                or exp.DataType.is_type(date_expr, exp.DataType.Type.TIMESTAMP)
            ):
                date_expr = f"CAST({date_expr} AS TIMESTAMP)"
            format_expr = self.convert_format_time(expression)
            return f"TO_CHAR({date_expr},'{format_expr}')"

        def bracket_sql(self, expression: exp.Bracket) -> str:
            """
            Convert bracket access to ELEMENT_AT function for E6 dialect.

            In E6:
            - col['key'] -> ELEMENT_AT(col, 'key')
            - arr[0] -> ELEMENT_AT(arr, 1)  (1-indexed in E6)
            - Inside VALUES: map[...] preserved as-is (Databricks uses MAP() with
              parens for constructors, so map[...] in INSERT VALUES is not ELEMENT_AT)
            """
            # A bracket index on a PARSE_JSON / variant root is variant navigation, not
            # array ELEMENT_AT (which the engine rejects for the {metadata, value}
            # variant struct PARSE_JSON produces). Render E6 colon syntax:
            # PARSE_JSON(c)[0] -> PARSE_JSON(c):[0].
            if self.from_dialect == "snowflake" and _is_variant_root(expression.this):
                return self._render_variant_colon(
                    _variant_root_value(expression.this), _bracket_path_segments(expression)
                )

            # SPLIT(...) is a Databricks/Spark 0-based array function, so SPLIT(x, d)[0] is the
            # first token. Emit the 1-based ELEMENT_AT, never a bare bracket: the native executor
            # reads a bracket from a transpiled dialect as already shifted to 1-based, so an
            # unshifted SPLIT(x, d)[1] returns the first token instead of the second. The
            # databricks reader takes the default ELEMENT_AT path below. The postgres reader (the
            # multidialect outer region) stored the author's 0-based index shifted down by 1
            # ([0] -> -1), so add 2 to land on ELEMENT_AT(..., 1).
            if self.from_dialect == "postgres" and isinstance(
                expression.this, (exp.Split, exp.RegexpSplit)
            ):
                idx = seq_get(
                    apply_index_offset(
                        expression.this, [e.copy() for e in expression.expressions], 2
                    ),
                    0,
                )
                return self.func("ELEMENT_AT", expression.this, idx)

            # Inside a VALUES clause, map[...] bracket syntax should be preserved
            # as-is. In Databricks MAP() with parens is the constructor; map[...]
            # in VALUES is a literal value that must not be rewritten to ELEMENT_AT.
            this = expression.this
            col_name = this.name if isinstance(this, exp.Column) else ""
            if col_name.upper() == "MAP" and len(expression.expressions) > 1:
                parent = expression.parent
                while parent:
                    if isinstance(parent, exp.Values):
                        expressions_sql = ", ".join(self.sql(e) for e in expression.expressions)
                        return f"{self.sql(expression, 'this')}[{expressions_sql}]"
                    parent = parent.parent

            func_name = (
                "TRY_ELEMENT_AT"
                if expression._meta and expression._meta.get("name", "").upper() == "TRY_ELEMENT_AT"
                else "ELEMENT_AT"
            )

            key_expr = seq_get(expression.expressions, 0)

            # For string keys (map access), use the key directly without index offset
            if key_expr and key_expr.is_string:
                return self.func(func_name, expression.this, key_expr)

            # For numeric keys (array access), apply index offset (E6 uses 1-based indexing)
            return self.func(
                func_name,
                expression.this,
                seq_get(
                    apply_index_offset(
                        expression.this,
                        expression.expressions,
                        1 - expression.args.get("offset", 0),
                    ),
                    0,
                ),
            )

        def generateseries_sql(self, expression: exp.GenerateSeries) -> str:
            start = expression.args["start"]
            end = expression.args["end"]
            step = expression.args.get("step")

            return self.func("SEQUENCE", start, end, step)

        def array_sql(self, expression: exp.Array) -> str:
            expressions_sql = ", ".join(self.sql(e) for e in expression.expressions)
            return f"ARRAY[{expressions_sql}]"

        def map_sql(self, expression: exp.Map | exp.VarMap) -> str:
            keys = expression.args.get("keys")
            values = expression.args.get("values")

            # Inside INSERT VALUES or UPDATE SET (but not inside a SELECT subquery),
            # map(...) is a literal map constructor — preserve as map('k1', 'v1', ...)
            # instead of rewriting to MAP[ARRAY[...], ARRAY[...]].
            parent = expression.parent
            while parent:
                if isinstance(parent, exp.Select):
                    break
                if isinstance(parent, (exp.Values, exp.Insert, exp.Update)):
                    if isinstance(keys, exp.Array) and isinstance(values, exp.Array):
                        interleaved = []
                        for k, v in zip(keys.expressions, values.expressions):
                            interleaved.extend([k, v])
                        return self.func("map", *interleaved, normalize=False)
                    return self.func("map", keys, values, normalize=False)
                parent = parent.parent

            final_keys = keys
            final_values = values
            if isinstance(keys, exp.Split):
                key_str = keys.this.this if isinstance(keys.this, exp.Literal) else None
                final_keys = f"'{key_str}'"

            if isinstance(values, exp.Split):
                values_str = values.this.this if isinstance(values.this, exp.Literal) else None
                final_values = f"'{values_str}'"

            return f"MAP[{self.sql(final_keys)},{self.sql(final_values)}]"

        def length_sql(self, expression: exp.Length) -> str:
            """
            Overrides the Length SQL generation for E6.

            Purpose:
            --------
            In Snowflake and BigQuery, the `Length` function has an optional `binary` argument that
            defaults to `True`. This supports the length of binary/hex strings. In the E6 dialect, we
            do not need this `binary` argument. So, this method strips out the `binary` behavior when
            generating the SQL for `Length`.

            Args:
                expression (exp.Length): The Length expression from the AST.

            Returns:
                str: The SQL for the `Length` function in E6, without the binary argument.
            """
            # Get the SQL representation of the column or expression whose length is to be calculated
            length_expr = self.sql(expression, "this")

            # Directly return the Length function call without considering binary behavior
            return f"LENGTH({length_expr})"

        def window_sql(self, expression: exp.Window) -> str:
            # Postgres/Tableau generates: COALESCE(col, 0) OVER (ORDER BY ... ROWS BETWEEN ...)
            # This is a cumulative sum pattern but COALESCE is a scalar function.
            # E6 requires OVER on aggregate functions only, so wrap COALESCE in SUM():
            #   SUM(COALESCE(col, 0)) OVER (ORDER BY ... ROWS BETWEEN ...)
            # Only triggers when all three conditions are met:
            #   1. from_dialect is postgres
            #   2. Window.this is specifically exp.Coalesce
            #   3. Window frame uses ROWS (cumulative aggregation pattern)
            if self.from_dialect == "postgres":
                this = expression.this
                spec = expression.args.get("spec")
                if (
                    isinstance(this, exp.Coalesce)
                    and isinstance(spec, exp.WindowSpec)
                    and spec.args.get("kind") == "ROWS"
                ):
                    expression.set("this", exp.Sum(this=this))
            return super().window_sql(expression)

        def anonymous_sql(self, expression: exp.Anonymous) -> str:
            # Map the function names that need to be rewritten with same order of arguments
            function_mapping_normal = {"REGEXP_INSTR": "INSTR"}
            # Use the unquoted function name so backtick-quoted names are not quoted in e6
            function_name = expression.name

            # Don't normalize (uppercase) qualified functions like schema.func()
            parent = expression.parent
            is_qualified = isinstance(parent, exp.Dot) and expression is parent.expression

            # Postgres: TRUNC with 1 arg is a no-op on integers (e.g. EXTRACT(YEAR ...)).
            # E6 expects TRUNC with 2 args, so strip it and return the inner expression.
            if (
                self.from_dialect == "postgres"
                and function_name.upper() == "TRUNC"
                and len(expression.expressions) == 1
            ):
                return self.sql(expression.expressions[0])

            # Databricks fn(x, "yyyy-MM-dd"): Postgres reads the "..." format as a column, so rebuild
            # the function as Databricks.
            if (
                self.from_dialect == "postgres"
                and not is_qualified
                and function_name.upper() in DATABRICKS_FORMAT_FUNCS
                and len(expression.expressions) == 2
            ):
                fmt = expression.expressions[1]
                if isinstance(fmt, exp.Column) and fmt.this.args.get("quoted") and not fmt.table:
                    fmt.replace(exp.Literal.string(fmt.name))
                    args = expression.expressions
                    return self.sql(exp.func(function_name, *args, dialect="databricks"))

            if function_name.upper() in function_mapping_normal:
                # Check if the function name needs to be mapped to a different one
                mapped_function = function_mapping_normal.get(function_name.upper(), function_name)

                # Generate the SQL for the mapped function with its expressions
                return self.func(mapped_function, *expression.expressions)

            elif function_name.lower() == "table":
                return f"{self.sql(*expression.expressions)}"

            if function_name.lower() == "from_json":
                for arg in expression.expressions:
                    if isinstance(arg, exp.Literal) and arg.is_string:
                        val = arg.this
                        if "value:" in val:
                            val = val.replace("value:", "`value`:")
                        # The schema arg is a TYPE descriptor: the engine re-parses this string's
                        # raw contents with its JsonSchema() type grammar (a sub-parser over the
                        # string body). That lexer skips whitespace but has no rule for a
                        # backslash, so a multi-line source schema -- whose real newlines are
                        # emitted as "\n" (backslash-n) -- dies with "Lexical error ...
                        # Encountered \". Whitespace is insignificant in a type descriptor, so
                        # collapse it (dropping the newlines) to keep the descriptor backslash-free.
                        if "<" in val:
                            val = " ".join(val.split())
                        if val != arg.this:
                            arg.set("this", val)

            return self.func(function_name, *expression.expressions, normalize=not is_qualified)

        def _reparse_databricks(self, sql: str) -> t.Optional[exp.Expression]:
            # HYBRID_MULTIDIALECT: parse verbatim source as Databricks, with STRING_ALIASES set to
            # the DBR_DOUBLE_QUOTED_IDENTIFIERS flag so an implicit `expr "alias"` parses as an
            # identifier alias. Shared by subquery_sql (a held-out Databricks subquery) and
            # join_sql (a held-out Databricks join sitting next to such a subquery).
            from sqlglot.dialects.databricks import Databricks, DBR_DOUBLE_QUOTED_IDENTIFIERS

            dbr = Databricks()
            parser = dbr.parser()
            parser.STRING_ALIASES = DBR_DOUBLE_QUOTED_IDENTIFIERS  # type: ignore[misc]
            return parser.parse(dbr.tokenize(sql), sql)[0]

        def _adjacent_join_tell(self, expression: exp.Subquery) -> bool:
            # The join condition next to a FROM-base subquery: when a sibling join's ON carries a
            # Databricks tell (an Anonymous), that ON links the subquery to Databricks-only syntax
            # (e.g. TIMESTAMPADD), so the subquery is Databricks too and must be reparsed as such.
            from_ = expression.parent
            if not isinstance(from_, exp.From):
                return False
            select = from_.parent
            if select is None:
                return False
            for join in select.args.get("joins") or []:
                on = join.args.get("on")
                if on is not None and on.find(exp.Anonymous):
                    return True
            return False

        def subquery_sql(self, expression: exp.Subquery, sep: str = " AS ") -> str:
            # HYBRID_MULTIDIALECT: a postgres-path subquery holding an Anonymous node (a function
            # Postgres can't resolve, e.g. TIMESTAMPADD -- a Databricks tell) is Databricks SQL.
            # Reparse its verbatim source (meta["raw_sql"]) as Databricks, with STRING_ALIASES set
            # to the DBR_DOUBLE_QUOTED_IDENTIFIERS flag so an implicit `expr "alias"` parses as an
            # identifier alias, and emit it from_dialect="databricks" so its constructs (SPLIT
            # indexing, CONCAT_WS null-handling, unit args, ...) keep Databricks semantics. If a
            # function is still Anonymous after the Databricks reparse it is unknown to both
            # dialects -> raise so it surfaces.
            raw = expression.meta.get("raw_sql")
            if (
                HYBRID_MULTIDIALECT
                and self.from_dialect == "postgres"
                and raw
                and expression.this is not None
                # a tell either in the subquery's own body (prune nested subqueries AND joins so an
                # outer wrapper doesn't catch one buried deeper), OR in an adjacent join's ON that
                # links to this subquery -- that join condition makes the subquery Databricks too
                and (
                    any(
                        isinstance(n, exp.Anonymous)
                        for n in expression.this.walk(
                            prune=lambda n: isinstance(n, (exp.Subquery, exp.Join))
                        )
                    )
                    or self._adjacent_join_tell(expression)
                )
            ):
                reparsed = self._reparse_databricks(raw[1:-1])
                if reparsed is not None:
                    if reparsed.find(exp.Anonymous):
                        raise ValueError(
                            "HYBRID_MULTIDIALECT: function unknown to both Postgres and Databricks"
                        )
                    alias = self.sql(expression, "alias")
                    inner_e6 = reparsed.sql(
                        dialect="e6", from_dialect="databricks", pretty=self.pretty
                    )
                    return f"({inner_e6}){sep}{alias}" if alias else f"({inner_e6})"

            return super().subquery_sql(expression, sep)

        def dot_sql(self, expression: exp.Dot) -> str:
            # In Databricks (default), `"X"` lexes as a string Literal, so an
            # ANSI-style column reference such as `"$Table"."col"` or
            # `"schema"."table"."col"` parses as a (possibly nested) Dot whose
            # operands are string Literals. Round-tripping that through the
            # default generator emits `'$Table'.'col'` / `'schema'.'table'.'col'`
            # which the e6 planner won't accept as a column reference.
            #
            # When a Dot's chain contains string Literals, recursively rebuild
            # the chain with each Literal coerced to a quoted Identifier, then
            # delegate to super for rendering. CONCAT args and other non-Dot
            # positions are untouched — they are not Dot operands. Other source
            # dialects (snowflake, e6) parse `"X"` as Identifier already, so
            # this path is a no-op for them.
            left = expression.args.get("this")
            right = expression.args.get("expression")

            def _has_string_literal(node: t.Optional[exp.Expression]) -> bool:
                if isinstance(node, exp.Literal) and node.is_string:
                    return True
                if isinstance(node, exp.Dot):
                    return _has_string_literal(node.args.get("this")) or _has_string_literal(
                        node.args.get("expression")
                    )
                return False

            if not (_has_string_literal(left) or _has_string_literal(right)):
                return super().dot_sql(expression)

            def _coerce(node: t.Optional[exp.Expression]) -> t.Optional[exp.Expression]:
                if isinstance(node, exp.Literal) and node.is_string:
                    return exp.to_identifier(node.name, quoted=True)
                if isinstance(node, exp.Dot):
                    return exp.Dot(
                        this=_coerce(node.args.get("this")),
                        expression=_coerce(node.args.get("expression")),
                    )
                return node.copy() if node is not None else node

            return super().dot_sql(exp.Dot(this=_coerce(left), expression=_coerce(right)))

        def to_timestamp_sql(self: E6.Generator, expression: exp.StrToTime) -> str:
            date_expr = expression.this
            # On the native executor, keep the Databricks format as written (same as
            # format_date_sql) and double its inner quotes.
            is_native = os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            if is_native and self.from_dialect == "databricks":
                from sqlglot.dialects.databricks import Databricks

                format_expr = Databricks().generator().format_time(expression)
                if format_expr:
                    return self.func("TO_TIMESTAMP", date_expr, format_expr.replace("\\'", "''"))
            format_expr = self.convert_format_time(expression)
            format_str = f"'{format_expr}'"
            return self.func("TO_TIMESTAMP", date_expr, format_str)

        def string_agg_sql(self: E6.Generator, expression: exp.GroupConcat) -> str:
            """
            Generate the SQL for the STRING_AGG or LISTAGG function in E6.

            This method handles differences between Snowflake and Databricks LISTAGG syntax:
            - Snowflake: LISTAGG(expr ORDER BY col, separator)
            - Databricks: LISTAGG(expr, separator) WITHIN GROUP (ORDER BY col)

            Args:
                expression (exp.GroupConcat): The AST expression for GROUP_CONCAT

            Returns:
                str: The SQL representation for STRING_AGG/LISTAGG with proper separator handling.
            """
            # Check if this is wrapped in WithinGroup (Databricks style)
            parent = expression.parent
            if isinstance(parent, exp.WithinGroup):
                # Handle Databricks-style: already has WITHIN GROUP structure
                separator = expression.args.get("separator")
                expr_1 = expression.this

                # Generate the LISTAGG part
                return self.func("LISTAGG", expr_1, separator or exp.Literal.string(""))

            # Handle standalone GroupConcat
            separator = expression.args.get("separator")
            expr_1 = expression.this

            # Check if coming from Snowflake with ORDER inside GroupConcat
            if self.from_dialect == "snowflake" and isinstance(expr_1, exp.Order):
                # Extract components from Snowflake-style LISTAGG
                column = expr_1.this
                order_expressions = []

                # Process ORDER expressions, filtering out separator
                for ordered in expr_1.expressions:
                    if isinstance(ordered.this, exp.Literal) and ordered.this.is_string:
                        # This is the separator, extract it if we don't have one
                        if not separator:
                            separator = ordered.this
                    else:
                        # This is an actual ORDER BY expression
                        order_expressions.append(ordered)

                listagg_expr = self.func("LISTAGG", column, separator or exp.Literal.string(""))

                if order_expressions:
                    # Create ORDER BY clause
                    order_sql = self.sql(exp.Order(expressions=order_expressions))
                    return f"{listagg_expr} WITHIN GROUP ({order_sql.lstrip()})"
                else:
                    return listagg_expr

            # Handle other cases (including DISTINCT)
            if separator is None and isinstance(expr_1, exp.Distinct):
                # If DISTINCT has two expressions, the second may represent the separator
                if len(expr_1.expressions) == 2 and isinstance(
                    expr_1.expressions[1], (exp.Literal, exp.Column, exp.Identifier)
                ):
                    separator = expr_1.expressions[1]  # Use second expression as separator

                    # Clone DISTINCT to keep it unchanged, then apply the first expression for aggregation
                    distinct_expr_clone = expr_1.copy()
                    distinct_expr_clone.set("expressions", [expr_1.expressions[0]])
                    expr_1 = distinct_expr_clone

            # Generate SQL using STRING_AGG/LISTAGG, with separator or default ''
            return self.func("LISTAGG", expr_1, separator or exp.Literal.string(""))

        # def concat_ws_sql(self: E6.Generator, expression: exp.ConcatWs) -> str:
        #     """
        #     Generate the SQL for the CONCAT_WS function in E6.
        #
        #     Implements Databricks CONCAT_WS behavior:
        #     - If sep is NULL the result is NULL (handled by e6 engine)
        #     - exprN that are NULL are ignored
        #     - If only separator provided or all exprN are NULL, returns empty string
        #     - Each exprN can be STRING or ARRAY of STRING
        #     - NULLs within arrays are filtered out
        #     - Arrays are flattened and individual elements joined with separator
        #     """
        #     if not expression.expressions:
        #         return "''"
        #
        #     # Extract separator and arguments
        #     separator = expression.expressions[0]
        #     args = expression.expressions[1:] if len(expression.expressions) > 1 else []
        #
        #     # If no arguments provided (only separator), return empty string
        #     if not args:
        #         return "''"
        #
        #     # Collect all non-NULL expression nodes (flattening arrays)
        #     array_expressions = []
        #
        #     for arg in args:
        #         if isinstance(arg, exp.Array):
        #             # For array arguments: add non-NULL elements
        #             for element in arg.expressions:
        #                 if not isinstance(element, exp.Null):
        #                     array_expressions.append(element)
        #         else:
        #             # For string arguments: add if not NULL
        #             if not isinstance(arg, exp.Null):
        #                 array_expressions.append(arg)
        #
        #     # If no elements after filtering, return empty string
        #     if not array_expressions:
        #         return "''"
        #
        #     # Single element case - just return the element
        #     if len(array_expressions) == 1:
        #         return self.sql(array_expressions[0])
        #
        #     # Multiple elements: create array and join with separator
        #     # Build: ARRAY_TO_STRING(ARRAY[element1, element2, ...], separator)
        #     # Create Array expression with the actual expression nodes
        #     array_expr = exp.Array(expressions=array_expressions)
        #
        #     # Use ARRAY_TO_STRING function directly instead of exp.ArrayToString
        #     # to avoid the ARRAY_JOIN mapping in TRANSFORMS
        #     return self.func("ARRAY_TO_STRING", array_expr, separator)

        # def struct_sql(self, expression: exp.Struct) -> str:
        #     struct_expr = expression.expressions
        #     return f"{struct_expr}"

        def group_sql_modified(self, expression: exp.Group) -> str:
            # E6 has no GROUP BY a, b WITH ROLLUP / WITH CUBE; on the native executor emit the
            # equivalent GROUP BY ROLLUP(a, b) / CUBE(a, b) (same rows).
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native" and expression.expressions:
                for key, kind in (("rollup", exp.Rollup), ("cube", exp.Cube)):
                    if any(not g.expressions for g in expression.args.get(key) or []):
                        expression = expression.copy()
                        expression.set(key, [kind(expressions=expression.expressions)])
                        expression.set("expressions", [])
                        break
            if os.getenv("IGNORE_DECIMAL_GROUP_BY", False) or (
                self.from_dialect and self.from_dialect.lower() == Dialect.get("databricks")
            ):
                expr = []
                for item in expression.expressions:
                    if isinstance(item, exp.Literal):
                        if (
                            not item.is_string
                            and not float(item.this).is_integer()
                            and float(item.this) < 1
                        ):
                            continue
                    expr.append(item)
                if (
                    not len(expr)
                    and not expression.args.get("grouping_sets")
                    and not expression.args.get("cube")
                    and not expression.args.get("rollup")
                    and not expression.args.get("totals")
                    and not expression.args.get("all")
                ):
                    # This is to handle the case where group by only contains a decimal value. There is no need for group by in this case
                    return ""
                expression_copy = expression.copy()
                expression_copy.set("expressions", expr)
                return self.group_sql(expression_copy)
            return self.group_sql(expression)

        def TsOrDsToDate_sql(self: E6.Generator, expression: exp.TsOrDsToDate) -> str:
            format_str = self.convert_format_time(expression)
            if format_str is None:
                return self.func("TO_DATE", expression.this)
            else:
                return self.func("TO_DATE", expression.this, add_single_quotes(format_str))

        def dateadd_sql(self, expression: exp.DateAdd) -> str:
            # On native executor, preserve the DBR source arity: 2-arg
            # DATE_ADD(date, n) (unit=None after parse) returns DATE in DBR,
            # so emit e6's 2-arg form to keep that return type. 3-arg input
            # keeps an explicit unit and stays 3-arg.
            # On java executor (default), always emit 3-arg with DAY filled in
            # for the 2-arg case — unchanged from prior behavior.
            unit = expression.args.get("unit")
            is_native = os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"

            if is_native and unit is None:
                # E6's 2-arg DATE_ADD(date, n) rejects a BIGINT count, so cast it to INT.
                n = expression.expression
                return self.func(
                    "DATE_ADD", expression.this, n if n.is_number else exp.cast(n, "INT")
                )

            return self.func(
                "DATE_ADD", unit_to_str(expression), _to_int(expression.expression), expression.this
            )

        def to_unix_timestamp_sql(
            self: E6.Generator, expression: exp.TimeToUnix | exp.StrToUnix
        ) -> str:
            format_str = None
            time_expr = expression.this
            format_expr = expression.args.get("format")

            # Java executor returns milliseconds so divide by 1000 to get seconds.
            # Native executor already returns seconds (matches Databricks) so skip the division.
            is_native = os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"

            if format_expr:
                format_str = format_expr.this
                for key, value in E6().TIME_MAPPING_FOR_PARSE_FUNCTIONS.items():
                    format_str = format_str.replace(key, value)

            # Generate final function with or without format argument
            if format_str:
                # Native executor doesn't implement PARSE_DATETIME, but its
                # TO_UNIX_TIMESTAMP accepts the format directly as a second
                # argument (Spark-style pattern), so emit
                # TO_UNIX_TIMESTAMP(<expr>, '<format>') and skip PARSE_DATETIME.
                if is_native:
                    return self.func("TO_UNIX_TIMESTAMP", time_expr, self.format_time(expression))
                parse_datetime_expr = exp.Anonymous(
                    this="PARSE_DATETIME", expressions=[exp.Literal.string(format_str), time_expr]
                )
                to_unix_expr = exp.Anonymous(
                    this="TO_UNIX_TIMESTAMP", expressions=[parse_datetime_expr]
                )
                return self.sql(exp.Div(this=to_unix_expr, expression=exp.Literal.number("1000")))

            # Wrap argument in CAST(... AS TIMESTAMP) since E6's TO_UNIX_TIMESTAMP
            # only accepts TIMESTAMP/DATE types, not integers or strings
            if not (
                isinstance(time_expr, exp.Cast)
                and time_expr.to.is_type(exp.DataType.Type.TIMESTAMP)
            ):
                time_expr = exp.Cast(this=time_expr, to=exp.DataType.build("TIMESTAMP"))

            to_unix_expr = exp.Anonymous(this="TO_UNIX_TIMESTAMP", expressions=[time_expr])
            if is_native:
                return self.sql(to_unix_expr)
            return self.sql(exp.Div(this=to_unix_expr, expression=exp.Literal.number("1000")))

        def join_sql(self, expression: exp.Join) -> str:
            # HYBRID_MULTIDIALECT: a postgres-path join whose ON holds an Anonymous node (a
            # function Postgres can't resolve, e.g. TIMESTAMPADD -- a Databricks tell) is
            # Databricks SQL. Reparse the join's verbatim source (meta["raw_sql"]) as Databricks
            # and emit it from_dialect="databricks", in place -- the subquery it sits next to
            # stays on the (dialect-agnostic) postgres path while this join renders as Databricks.
            raw = expression.meta.get("raw_sql")
            on = expression.args.get("on")
            if (
                HYBRID_MULTIDIALECT
                and self.from_dialect == "postgres"
                and raw
                and on is not None
                and any(
                    isinstance(n, exp.Anonymous)
                    for n in on.walk(prune=lambda n: isinstance(n, exp.Subquery))
                )
            ):
                wrapped = self._reparse_databricks(f"SELECT 1 FROM t {raw}")
                joins = wrapped.args.get("joins") if wrapped is not None else None
                if joins:
                    reparsed = joins[0]
                    if reparsed.find(exp.Anonymous):
                        raise ValueError(
                            "HYBRID_MULTIDIALECT: function unknown to both Postgres and Databricks"
                        )
                    # Render the reparsed join through this generator (not a fresh .sql()) so its
                    # leading separator and ON indentation match the surrounding query; flip
                    # from_dialect to databricks for the span so the ON keeps Databricks semantics.
                    prev = self.from_dialect
                    self.from_dialect = "databricks"
                    try:
                        return super().join_sql(reparsed)
                    finally:
                        self.from_dialect = prev

            # Native E6 rejects a join operator before a Spark "LATERAL VIEW <generator>": the
            # LATERAL VIEW is a FROM-clause, not a join operand, so "CROSS JOIN LATERAL VIEW ..."
            # / ", LATERAL VIEW ..." fail to parse. An ANSI "t s, LATERAL explode(...)" reaches
            # here as a Join wrapping that lateral (lateral_sql renders it as LATERAL VIEW), so
            # emit the lateral bare and drop the CROSS JOIN / comma operator.
            is_native = os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            this = expression.this
            if (
                is_native
                and self.from_dialect != "snowflake"
                and isinstance(this, exp.Lateral)
                and isinstance(this.this, exp.Explode)
            ):
                return self.sql(this)

            return super().join_sql(expression)

        def lateral_sql(self, expression: exp.Lateral) -> str:
            # Keep Snowflake LATERAL FLATTEN(...) as native FLATTEN so the E6 planner
            # expands it, instead of converting to LATERAL VIEW EXPLODE. The default
            # FLATTEN output columns (SEQ, KEY, PATH, INDEX, VALUE, THIS) the Snowflake
            # reader auto-adds to the alias are dropped -- they aren't in the source
            # query and would only cause identifier-quoting mismatches.
            if self.from_dialect == "snowflake" and isinstance(expression.this, exp.Explode):
                flatten = self._flatten_passthrough_sql(expression.this)
                alias = expression.args.get("alias")
                name = alias.name if alias else ""
                return self.seg(f"LATERAL {flatten} AS {name}" if name else f"LATERAL {flatten}")

            # A plain "LATERAL (subquery)" is a standard SQL correlated derived table, not
            # Spark's "LATERAL VIEW <generator>". Only the latter is a view; a subquery must
            # emit plain LATERAL (the base generator branches on the `view` flag correctly).
            if not expression.args.get("view") and isinstance(expression.this, exp.Subquery):
                return super().lateral_sql(expression)

            expression.set("view", True)
            this = self.sql(expression, "this")

            alias = expression.args["alias"]
            columns = self.expressions(alias, key="columns", flat=True)
            columns_cleaned = columns.replace('"', "")

            table = f"{alias.name}" if alias and alias.name else ""
            columns = (
                f"{columns}"
                if columns and not columns_cleaned == "SEQ, KEY, PATH, INDEX, VALUE, THIS"
                else ""
            )

            op_sql = self.seg(f"LATERAL VIEW{' OUTER' if expression.args.get('outer') else ''}")

            if table and columns:
                return f"{op_sql}{self.sep()}{this} {table} AS {columns}"
            elif table:
                return f"{op_sql}{self.sep()}{this} AS {table}"
            elif columns:
                return f"{op_sql}{self.sep()}{this} AS {columns}"
            else:
                return f"{op_sql}{self.sep()}{this}"

        def not_sql(self, expression: exp.Not) -> str:
            expr = expression.this
            if isinstance(expr, exp.Is):
                return f"{self.sql(expr.this)} IS NOT {self.sql(expr.expression)}"
            else:
                return super().not_sql(expression)

        # def column_sql(self, expression: exp.Column) -> str:
        #     """
        #     Override to skip table identifier when Star has an EXCEPT clause.
        #
        #     For E6 dialect, `table.* EXCEPT(col)` should become `* EXCEPT(col)`
        #     without the table prefix.
        #     """
        #     this = expression.args.get("this")
        #
        #     # Check if this column is inside a Star's except clause - skip table identifier
        #     parent = expression.parent
        #     if isinstance(parent, exp.Star) and parent.args.get("except"):
        #         # Return only the column name without table prefix
        #         return self.sql(this)
        #
        #     # Default behavior for all other cases
        #     return super().column_sql(expression)

        def median_sql(self, expression: exp.Median):
            if not self.SUPPORTS_MEDIAN:
                this = expression.this

                # Check if Distinct keyword is present at the start
                if this and isinstance(this, exp.Distinct):
                    return self.function_fallback_sql(expression)

                order_by = exp.Order(expression=expression.this)
                order_by_column = f" {order_by} {this}"
                percentile_cont_expr = exp.PercentileCont(this=exp.Literal.number(0.5))
                within_group = exp.WithinGroup(
                    this=percentile_cont_expr, expression=order_by_column
                )
                return f"{within_group}"

            return self.function_fallback_sql(expression)

        def from_unixtime_sql(
            self: E6.Generator, expression: exp.UnixToTime | exp.UnixToStr
        ) -> str:
            unix_expr = expression.this
            format_expr = expression.args.get("format")
            scale_expr = expression.args.get("scale")

            # Databricks TO_TIMESTAMP(x) is a cast, but Postgres parses it as UnixToTime
            # (epoch->timestamp) -> wrong on E6. In the hybrid path a Postgres UnixToTime
            # only comes from TO_TIMESTAMP, so emit the Databricks cast.
            if (
                HYBRID_MULTIDIALECT
                and self.from_dialect == "postgres"
                and isinstance(expression, exp.UnixToTime)
                and not format_expr
                and not scale_expr
            ):
                return f"CAST({self.sql(unix_expr)} AS TIMESTAMP)"

            # The native executor implements these Databricks functions, and reads Databricks
            # format tokens (as in format_date_sql), so keep the call and its source format.
            if (
                os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
                and self.from_dialect == "databricks"
            ):
                name = (expression.meta.get("name") or "").upper()
                if name in ("TIMESTAMP_SECONDS", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS"):
                    return self.func(name, unix_expr)
                if name == "FROM_UNIXTIME" and format_expr is not None and format_expr.is_string:
                    from sqlglot.dialects.databricks import Databricks
                    from sqlglot.time import format_time

                    databricks_format = format_time(
                        format_expr.name,
                        Databricks.INVERSE_TIME_MAPPING,
                        Databricks.INVERSE_TIME_TRIE,
                    )
                    databricks_format = (databricks_format or "").replace("'", "''")
                    return self.func(name, unix_expr, f"'{databricks_format}'")

            # If scale is seconds, use FROM_UNIXTIME_WITHUNIT
            if scale_expr and scale_expr.this == "seconds":
                return self.func("FROM_UNIXTIME_WITHUNIT", unix_expr, scale_expr)
            # If scale is milliseconds, use FROM_UNIXTIME_WITHUNIT
            if scale_expr and scale_expr.this == "milliseconds":
                return self.func("FROM_UNIXTIME_WITHUNIT", unix_expr, scale_expr)
            if scale_expr and scale_expr.this == "microseconds":
                # Convert microseconds to milliseconds by dividing by 1000
                unix_expr_div = exp.Div(this=unix_expr, expression=exp.Literal.number(1000))
                scale_expr = exp.Literal.string("milliseconds")
                return self.func("FROM_UNIXTIME_WITHUNIT", unix_expr_div, scale_expr)

            if not format_expr:
                return self.func("FROM_UNIXTIME", unix_expr)
            format_expr_modified = self.convert_format_time(format_expr)
            format_expr_modified = add_single_quotes(format_expr_modified)

            if isinstance(unix_expr, (exp.TimeToUnix, exp.StrToUnix)):
                return self.func("FORMAT_TIMESTAMP", unix_expr.this, format_expr_modified)

            return self.func(
                "FORMAT_TIMESTAMP", self.func("FROM_UNIXTIME", unix_expr), format_expr_modified
            )

        def from_iso8601_timestamp_sql(self, expression: exp.FromISO8601Timestamp) -> str:
            return f"CAST({self.sql(expression.this)} AS timestamp_tz)"

        def timestamp_diff_sql(self, expression: exp.TimestampDiff) -> str:
            # E6 only accepts the unit-first form TIMESTAMP_DIFF(unit, start, end).
            return self.func(
                "TIMESTAMP_DIFF", unit_to_str(expression), expression.expression, expression.this
            )

        def attimezone_sql(self, expression: exp.AtTimeZone) -> str:
            datetime_str = expression.this
            name: str = "DATETIME"

            meta: Optional[dict[str, Any]] = expression._meta
            if meta is not None:
                raw_name: Any = meta.get("name")
                if isinstance(raw_name, str) and raw_name.lower() == "from_utc_timestamp":
                    name = "FROM_UTC_TIMESTAMP"

            zone = expression.args.get("zone")
            return self.func(name, datetime_str, zone)

        def json_format_sql(self, expression: exp.JSONFormat) -> str:
            inner = expression.this
            if isinstance(inner, exp.Cast) and inner.to.this == exp.DataType.Type.JSON:
                return self.func("TO_JSON", inner.this)
            return self.func("TO_JSON", inner)

        def _render_variant_colon(self, root, segments) -> str:
            # E6 variant navigation: PARSE_JSON(c):[0]:id  (subscript -> :[i], key -> :name).
            sql = self.sql(root)
            for seg in segments:
                if isinstance(seg, exp.JSONPathSubscript):
                    sql += f":[{seg.this}]"
                elif isinstance(seg, exp.JSONPathKey):
                    key = seg.this
                    # E6's colon-path grammar rejects a bare reserved word after ':', so any
                    # E6 reserved word (not just a datatype keyword, e.g. LIMIT/FROM/ORDER)
                    # must be double-quoted: col:"limit".
                    if (
                        key in self.RESERVED_DATATYPE_KEYWORDS
                        or (isinstance(key, str) and key.lower() in self.RESERVED_KEYWORDS)
                        or seg.args.get("escape")
                    ):
                        sql += f':"{key}"'
                    else:
                        sql += f":{key}"
            return sql

        def json_extract_sql(self, e: exp.JSONExtract | exp.JSONExtractScalar):
            # Postgres arrow access (-> / ->>) reaches the transpiler only from the
            # Postgres-facing client layer pulling a field out of a column that is a
            # Databricks MAP in E6 (the cube model itself accesses that map by dot key).
            # On a map, `->`/`->>` is key lookup, not JSON navigation, so render it with E6
            # colon syntax map:key and drop the Postgres-only ::jsonb cast on the operand
            # (CAST(x AS JSONB) -> x): E6 has no JSONB type and the colon path reads the map
            # directly. Only a single top-level key is rewritten; anything else falls through
            # to JSON_EXTRACT below. only_json_types=True marks the Postgres `->`/`->>` arrow
            # specifically (set by the ARROW/DARROW builders); the JSON_EXTRACT /
            # JSON_EXTRACT_PATH[_TEXT] functions parse into the same node without it, so this
            # guard keeps the colon rewrite to the arrow alone.
            if (
                HYBRID_MULTIDIALECT
                and self.from_dialect == "postgres"
                and e.args.get("only_json_types")
                and isinstance(e.expression, exp.JSONPath)
            ):
                path_expressions = e.expression.expressions
                if (
                    len(path_expressions) == 2
                    and isinstance(path_expressions[0], exp.JSONPathRoot)
                    and isinstance(path_expressions[1], exp.JSONPathKey)
                ):
                    operand = e.this.this if isinstance(e.this, exp.Paren) else e.this
                    if isinstance(operand, exp.Cast) and operand.is_type(exp.DataType.Type.JSONB):
                        operand = operand.this
                    key = path_expressions[1].this
                    # E6's colon-path grammar rejects a bare reserved word after ':', so any
                    # E6 reserved word (e.g. LIMIT/FROM/ORDER, or a datatype keyword) must be
                    # double-quoted: map:"limit".
                    if (
                        key in self.RESERVED_DATATYPE_KEYWORDS
                        or (isinstance(key, str) and key.lower() in self.RESERVED_KEYWORDS)
                        or e.expression.args.get("escape")
                    ):
                        return f'{self.sql(operand)}:"{key}"'
                    return f"{self.sql(operand)}:{key}"

            # Check if this is Databricks colon syntax (marked with variant_extract=True)
            variant_extract_flag = getattr(e, "variant_extract", False) or e.args.get(
                "variant_extract", False
            )

            # Snowflake variant navigation (PARSE_JSON(c)[0]:id, PARSE_JSON(c):[0]:id,
            # PARSE_JSON(c)::ARRAY[0]:id) -> E6 colon syntax PARSE_JSON(c):[0]:id. The
            # leading [i] index folds into the colon path and a redundant ::ARRAY cast
            # is dropped. (Was previously wrapped in ELEMENT_AT/JSON_EXTRACT.)
            if self.from_dialect == "snowflake" and variant_extract_flag:
                parts = _variant_extract_parts(e)
                if parts is not None:
                    return self._render_variant_colon(*parts)

            if self.from_dialect == "databricks" and variant_extract_flag:
                if isinstance(e.expression, exp.JSONPath):
                    # Check if this is a simple path (only JSONPathRoot + single JSONPathKey)
                    path_expressions = e.expression.expressions
                    if (
                        len(path_expressions) == 2
                        and isinstance(path_expressions[0], exp.JSONPathRoot)
                        and isinstance(path_expressions[1], exp.JSONPathKey)
                    ):
                        path_key = path_expressions[1].this
                        # E6's colon-path grammar rejects a bare reserved word after ':', so
                        # any E6 reserved word (not just a datatype keyword, e.g.
                        # LIMIT/FROM/ORDER) must be double-quoted: col:"limit".
                        if (
                            path_key in self.RESERVED_DATATYPE_KEYWORDS
                            or (
                                isinstance(path_key, str)
                                and path_key.lower() in self.RESERVED_KEYWORDS
                            )
                            or e.expression.args.get("escape")
                        ):
                            return f'{self.sql(e.this)}:"{path_key}"'
                        return f"{self.sql(e.this)}:{path_key}"
                # Fallback if not JSONPath format
                elif isinstance(e.expression, exp.Literal):
                    return f"{self.sql(e.this)}:{e.expression.this}"

            path = e.expression
            if self.from_dialect == "databricks":
                # Check if path is a placeholder (either as expression or already converted to string)
                path_sql = self.sql(path)
                is_placeholder = isinstance(path, exp.Placeholder) or path_sql == "?"

                if not is_placeholder:
                    if not path_sql.startswith("'$."):
                        if path_sql.startswith("["):
                            escaped = ("$" + path_sql).replace("'", "\\'")
                            path = f"'{escaped}'"
                        else:
                            path = add_single_quotes("$." + path_sql)
                    else:
                        path = path_sql

            # On the native executor, keep a Databricks GET_JSON_OBJECT as is: E6 supports it
            # with the same results, whereas its JSON_EXTRACT returns JSON text (quoted strings),
            # so e.g. JSON_EXTRACT(j, '$.s') = 'ok' never matches.
            if (
                isinstance(e, databricks.GetJsonObject)
                and os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            ):
                return self.func("GET_JSON_OBJECT", e.this, path)

            return self.func("JSON_EXTRACT", e.this, path)

        def split_sql(self, expression: exp.Split | exp.RegexpSplit):
            this = expression.this
            delimitter = expression.expression
            if (
                expression.find_ancestor(exp.VarMap)
                and this
                and delimitter
                and this.is_string
                and delimitter.is_string
                # and delimitter.this not in this.this
                # and not len(expression.args) == 3
            ):
                return f"{this}"
            return rename_func("SPLIT")(self, expression)

        def concatws_sql(self, expression: exp.ConcatWs) -> str:
            # E6's native CONCAT_WS already skips NULL arguments (like Databricks and
            # Postgres). The base generator wraps each arg in COALESCE(x, '') when the
            # source tags the node coalesce=True (the Postgres reader does) -- which is wrong
            # for CONCAT_WS: it turns a skipped NULL into an included empty string, so
            # CONCAT_WS('~', a, b) with a NULL becomes 'a~~b' instead of 'a~b'. Emit the
            # separator and arguments verbatim so E6's native NULL-skipping applies.
            return self.func("CONCAT_WS", *expression.expressions)

        def double_colon_interval_sql(self, expression: exp.Cast) -> str:
            """
            Handle ::INTERVAL casting for column concatenation patterns.
            Transform ((expr) || 'unit')::INTERVAL to INTERVAL expr 'unit'
            """
            # Check if this is an INTERVAL cast with pipe concatenation
            dpipe = expression.find(exp.DPipe)

            if (
                expression.is_type(exp.DataType.Type.INTERVAL)
                and dpipe
                and dpipe.expression.is_string
            ):
                # Get the left expression, handling parentheses
                left_expr = dpipe.this.unalias()
                if isinstance(left_expr, exp.Paren):
                    left_expr = left_expr.this.unalias()

                # Transform any (expr || 'string')::INTERVAL pattern
                unit_str = dpipe.expression.this.strip()

                # Convert plural units to singular using TIME_PART_SINGULARS
                unit_upper = unit_str.upper()
                if unit_upper in self.TIME_PART_SINGULARS:
                    unit_str = self.TIME_PART_SINGULARS[unit_upper].lower()

                # Generate INTERVAL expr 'unit' format
                left_sql = self.sql(left_expr)
                # Add parentheses for complex expressions
                if not isinstance(left_expr, exp.Column):
                    left_sql = f"({left_sql})"

                unit_literal = exp.Literal.string(unit_str)
                unit_sql = self.sql(unit_literal)
                if unit_str.upper() in self.BARE_EXPRESSION_INTERVAL_UNITS:
                    unit_sql = unit_str.upper()

                return f"INTERVAL {left_sql} {unit_sql}"

            # Not our target pattern - use normal cast
            return super().cast_sql(expression)

        def date_diff_sql(self, expression: exp.DateDiff) -> str:
            # Databricks DATEDIFF(end, start) mis-parsed as Postgres in the hybrid path
            # keeps E6's Databricks arg order (end, start, unit) instead of the Postgres
            # order (unit, start, end), which E6 reads with unit as the first date -> NULL.
            if HYBRID_MULTIDIALECT and self.from_dialect == "postgres":
                return self.func(
                    "DATE_DIFF", expression.this, expression.expression, unit_to_str(expression)
                )
            return self.func(
                "DATE_DIFF",
                unit_to_str(expression),
                expression.expression,
                expression.this,
            )

        @staticmethod
        def _is_date_type(node: exp.Expression) -> bool:
            """Check if an expression is known to evaluate to a date/timestamp type.

            Only returns True when the AST makes the type unambiguous — explicit
            CAST(... AS DATE/TIMESTAMP), DATE literals, or CURRENT_DATE/CURRENT_TIMESTAMP.
            Bare column references are *not* matched because we cannot know their
            runtime type from the AST alone.
            """
            if isinstance(node, exp.Cast):
                to_type = node.args.get("to")
                if to_type and to_type.this in (
                    exp.DataType.Type.DATE,
                    exp.DataType.Type.TIMESTAMP,
                    exp.DataType.Type.TIMESTAMPTZ,
                    exp.DataType.Type.TIMESTAMPLTZ,
                    exp.DataType.Type.TIMESTAMPNTZ,
                ):
                    return True
            if isinstance(node, (exp.CurrentDate, exp.CurrentTimestamp)):
                return True

            if isinstance(node, exp.Paren):
                return E6.Generator._is_date_type(node.this)
            return False

        def sub_sql(self, expression: exp.Sub) -> str:
            """Convert Postgres date/timestamp subtraction to DATE_DIFF.

            In Postgres, ``date1 - date2`` returns an integer (number of days).
            The e6 engine does not support the ``-`` operator between DATE operands,
            so we rewrite it as ``DATE_DIFF(date1, date2)`` which has the same
            semantics (returns days when called with two arguments).

            The transformation only fires when:
              - ``from_dialect`` is ``postgres`` (other dialects may give ``-`` a
                different meaning, e.g. numeric subtraction), AND
              - **both** operands are unambiguously date/timestamp-typed in the AST
                (explicit CAST, DATE literal, CURRENT_DATE, etc.).

            It also handles a mis-parenthesized pattern from BI tools where
            ``X * DATE1 - DATE2`` is parsed as ``(X * DATE1) - DATE2`` due to
            standard operator precedence, but the intended meaning is
            ``X * (DATE1 - DATE2)``.  Since ``integer * date`` is invalid in
            Postgres too, the only valid interpretation is the latter.  We
            restructure it as ``X * DATE_DIFF(DATE1, DATE2)``.
            """
            if not (self.from_dialect and self.from_dialect == "postgres"):
                return self.binary(expression, "-")

            lhs = expression.this
            rhs = expression.expression

            # Standard case: DATE - DATE -> DATE_DIFF(date1, date2)
            if self._is_date_type(lhs) and self._is_date_type(rhs):
                return self.func("DATE_DIFF", lhs, rhs)

            if isinstance(lhs, exp.Mul) and self._is_date_type(rhs):
                mul_left = lhs.this
                mul_right = lhs.expression
                if self._is_date_type(mul_right):
                    # (X * DATE1) - DATE2 -> X * DATE_DIFF(DATE1, DATE2)
                    date_diff = self.func("DATE_DIFF", mul_right, rhs)
                    return f"{self.sql(mul_left)} * {date_diff}"
                if self._is_date_type(mul_left):
                    # (DATE1 * X) - DATE2 -> X * DATE_DIFF(DATE1, DATE2)
                    date_diff = self.func("DATE_DIFF", mul_left, rhs)
                    return f"{self.sql(mul_right)} * {date_diff}"

            return self.binary(expression, "-")

        def add_sql(self, expression: exp.Add) -> str:
            """Convert Postgres date addition to DATE_ADD.

            In Postgres:
              - ``date + integer`` adds N days to the date.
              - ``date + interval`` adds the interval to the date.

            The e6 engine does not support the ``+`` operator between DATE and
            INTEGER/INTERVAL operands.  This rewrites:
              - ``date + N``        ->  ``DATE_ADD('DAY', N, date)``
              - ``date + INTERVAL`` ->  ``DATE_ADD(unit, amount, date)``
            """
            if not (
                self.from_dialect
                and self.from_dialect == "postgres"
                and self._is_date_type(expression.this)
            ):
                return self.binary(expression, "+")

            rhs = expression.expression

            # DATE + DATE is invalid in Postgres too — don't transform
            if self._is_date_type(rhs):
                return self.binary(expression, "+")

            # Unwrap parentheses for type inspection
            unwrapped_rhs = rhs
            while isinstance(unwrapped_rhs, exp.Paren):
                unwrapped_rhs = unwrapped_rhs.this

            if isinstance(unwrapped_rhs, exp.Interval):
                unit = unwrapped_rhs.args.get("unit")
                unit_str = unit.name if unit else "DAY"
                return self.func(
                    "DATE_ADD",
                    exp.Literal.string(unit_str),
                    unwrapped_rhs.this,
                    expression.this,
                )

            # date + -N * INTERVAL -> date - N * INTERVAL; date + N * INTERVAL stays as is
            if isinstance(unwrapped_rhs, exp.Mul) and isinstance(
                unwrapped_rhs.expression, exp.Interval
            ):
                if isinstance(unwrapped_rhs.this, exp.Neg):
                    return self.sql(
                        exp.Sub(
                            this=expression.this,
                            expression=exp.Mul(
                                this=unwrapped_rhs.this.this,
                                expression=unwrapped_rhs.expression,
                            ),
                        )
                    )
                return self.binary(expression, "+")

            return self.func(
                "DATE_ADD",
                exp.Literal.string("DAY"),
                expression.expression,
                expression.this,
            )

        def time_sql(self, expression: exp.Time) -> str:
            """
            Transform TIME(expression) to CONCAT format for E6.

            Snowflake TIME(expr) -> E6 CONCAT(LPAD(HOUR(expr), 2, '0'), ':', ...)

            Args:
                expression: The TIME expression to transform

            Returns:
                SQL string in CONCAT format with zero-padded time components
            """
            if not self.from_dialect == Dialect.get("snowflake"):
                return self.func("TIME", expression.this)
            # Get the expression inside TIME()
            time_expr = expression.this

            # Helper to create LPAD(function(expr), 2, '0')
            def create_lpad_component(func_name: str):
                return self.func(
                    "LPAD",
                    self.func(func_name, time_expr),
                    exp.Literal.number(2),
                    exp.Literal.string("0"),
                )

            # Generate CONCAT directly with all arguments
            return self.func(
                "CONCAT",
                create_lpad_component("HOUR"),
                exp.Literal.string(":"),
                create_lpad_component("MINUTE"),
                exp.Literal.string(":"),
                create_lpad_component("SECOND"),
            )

        # Define how specific expressions should be transformed into SQL strings
        TRANSFORMS = {
            **generator.Generator.TRANSFORMS,
            exp.Anonymous: anonymous_sql,
            exp.Any: lambda self, e: self.any_sql(e).replace("ANY", "SOME"),
            exp.Cast: transforms.preprocess([epoch_cast_to_ts_e6]),
            exp.FindInSet: lambda self, e: self.func(
                "ARRAY_POSITION", e.this, self.func("SPLIT", e.expression, exp.Literal.string(","))
            ),
            exp.AnyValue: rename_func("ARBITRARY"),
            exp.ApproxDistinct: rename_func("APPROX_COUNT_DISTINCT"),
            exp.ApproxQuantile: rename_func("APPROX_PERCENTILE"),
            exp.ArgMax: rename_func("MAX_BY"),
            exp.ArgMin: rename_func("MIN_BY"),
            exp.Array: array_sql,
            exp.Typeof: rename_func("TYPEOF"),
            exp.ArrayAgg: rename_func("ARRAY_AGG"),
            exp.ArrayConcat: rename_func("ARRAY_CONCAT"),
            exp.ArrayIntersect: rename_func("ARRAY_INTERSECT"),
            exp.ArrayContains: rename_func("ARRAY_CONTAINS"),
            exp.ArrayFilter: filter_array_sql,
            exp.ArrayToString: rename_func("ARRAY_JOIN"),
            exp.ArraySize: lambda self, e: rename_func(
                "ARRAY_SIZE"
                if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
                and self.from_dialect == "databricks"
                and (e.meta.get("name") or "").upper() == "ARRAY_SIZE"
                else "size"
            )(self, e),
            exp.ArraySlice: lambda self, e: self.func(
                "ARRAY_SLICE",
                e.args.get("this"),
                e.args.get("from_index"),
                e.args.get("length")
                if e.args.get("is_index")
                else e.args.get("length") + e.args.get("from_index"),
            ),
            exp.ArrayUniqueAgg: lambda self, e: f"ARRAY_AGG(DISTINCT {self.sql(e, 'this')})",
            exp.ArrayPosition: lambda self, e: self.func("ARRAY_POSITION", e.expression, e.this),
            exp.SafeDivide: rename_func("TRY_DIVIDE"),
            exp.TableFromRows: tablefromrows_sql,
            exp.AtTimeZone: attimezone_sql,
            exp.BitwiseLeftShift: lambda self, e: self.func("SHIFTLEFT", e.this, e.expression),
            exp.BitwiseNot: lambda self, e: self.func("BITWISE_NOT", e.this),
            exp.BitwiseAnd: lambda self, e: self.func("BITWISE_AND", e.this, e.expression),
            exp.BitwiseOr: lambda self, e: self.func("BITWISE_OR", e.this, e.expression),
            exp.BitwiseRightShift: lambda self, e: self.func("SHIFTRIGHT", e.this, e.expression),
            exp.BitwiseXor: lambda self, e: self.func("BITWISE_XOR", e.this, e.expression),
            exp.Bracket: bracket_sql,
            # We mapped this believing that for most of the cases,
            # CONCAT function in other dialects would mostly use for ARRAY concatenation
            exp.Concat: rename_func("CONCAT"),
            # exp.ConcatWs: concat_ws_sql,
            exp.Contains: rename_func("CONTAINS_SUBSTR"),
            exp.CurrentDate: lambda *_: "CURRENT_DATE",
            exp.CurrentTimestamp: lambda *_: "CURRENT_TIMESTAMP",
            exp.Coalesce: coalesce_sql,
            exp.Date: lambda self, e: self.func("DATE", e.this),
            # follows signature DATE_DIFF([ <unit>,] <date_expr1>, <date_expr2>) of E6. => date_expr1 - date_expr2, so interchanging the second and third arg
            exp.DateDiff: date_diff_sql,  # lambda self, e: self.func("DATEDIFF", e.this, e.expression, unit_to_str(e)),
            exp.DateSub: rename_func("DATE_SUB"),
            exp.DateTrunc: lambda self, e: self.func("DATE_TRUNC", unit_to_str(e), e.this),
            exp.Datetime: lambda self, e: self.func("DATETIME", e.this, e.expression),
            exp.Day: rename_func("DAYS"),
            exp.DayOfMonth: rename_func("DAYS"),
            exp.DayOfWeekIso: rename_func("DAYOFWEEKISO"),
            exp.DayOfWeek: rename_func("DAYOFWEEK"),
            exp.DayOfYear: extract_sql,
            exp.Dot: lambda self, e: self.dot_sql(e),
            exp.Encode: lambda self, e: self.func("ENCODE", e.this, e.args.get("charset"))
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            and self.from_dialect == "databricks"
            else self.func("TO_UTF8", e.this),
            exp.Exists: lambda self, e: self.exists_sql(e),
            exp.Explode: explode_sql,
            exp.Extract: extract,
            exp.FirstValue: rename_func("FIRST_VALUE"),
            exp.First: rename_func("FIRST_VALUE"),
            exp.Format: rename_func("FORMAT"),
            exp.FormatDatetime: rename_func("FORMAT_DATETIME"),
            exp.FromBase64: rename_func("unbase64"),
            exp.FromTimeZone: lambda self, e: self.func(
                "TO_UTC_TIMESTAMP", e.this, e.args.get("zone")
            )
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            and self.from_dialect == "databricks"
            else self.func("CONVERT_TIMEZONE", e.args.get("zone"), "'UTC'", e.this),
            exp.ConvertTimezone: rename_func("CONVERT_TIMEZONE"),
            exp.FromISO8601Timestamp: from_iso8601_timestamp_sql,
            exp.GenerateSeries: generateseries_sql,
            exp.Group: group_sql_modified,
            exp.GroupConcat: string_agg_sql,
            exp.Hex: rename_func("TO_HEX"),
            exp.Interval: interval_sql,
            exp.JSONExtract: json_extract_sql,
            databricks.GetJsonObject: json_extract_sql,
            databricks.Explain: lambda self, e: f"EXPLAIN {self.sql(e, 'statement')}",
            exp.JSONExtractScalar: json_extract_sql,
            exp.JSONFormat: json_format_sql,
            exp.JSONObject: lambda self, e: self.func("NAMED_STRUCT", e.this, *e.expressions),
            exp.LastDay: _last_day_sql,
            exp.LastValue: rename_func("LAST_VALUE"),
            exp.NextDay: _next_day_sql,
            exp.Length: length_sql,
            exp.Log: lambda self, e: self.func(e.meta["name"].upper(), e.expression)
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            and self.from_dialect == "databricks"
            and (e.meta.get("name") or "").upper() in ("LOG10", "LOG2")
            else self.func("LOG", e.this, e.expression)
            if e.expression
            else self.func("LOG", exp.Literal.number("2.718281828459045"), e.this),
            # DBR parses single-argument LOG(x) into an Ln node (it treats log as
            # natural log) that keeps the original name in meta; give it the base
            # e explicitly. A genuine LN(x) is left as-is.
            exp.Ln: lambda self, e: self.func(
                "LOG", exp.Literal.number("2.718281828459045"), e.this
            )
            if (e.meta.get("name") or "").lower() == "log"
            else self.func("LN", e.this),
            exp.Lower: rename_func("LOWER"),
            exp.LogicalOr: rename_func("BOOL_OR"),
            exp.MakeInterval: lambda self, e: make_interval_sql(self, e)
            if self.from_dialect == "databricks"
            else self.makeinterval_sql(e),
            databricks.DatabricksMakeInterval: make_interval_sql,
            exp.Map: lambda self, e: self.func(
                "MAP_FROM_ARRAYS", e.args.get("keys"), e.args.get("values")
            )
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            and self.from_dialect == "databricks"
            else self.map_sql(e),
            exp.Max: max_or_greatest,
            exp.MD5Digest: lambda self, e: self.func("MD5", e.this),
            exp.Min: min_or_least,
            exp.Mod: lambda self, e: self.func("MOD", e.this, e.expression),
            exp.Nullif: rename_func("NULLIF"),
            exp.Pow: rename_func("POWER"),
            exp.Quarter: lambda self, e: self.extract_sql(
                exp.Extract(this=exp.Var(this="QUARTER"), expression=e.this)
            ),
            # Databricks REGEXP_SUBSTR and REGEXP_EXTRACT both parse to RegexpExtract, but
            # only REGEXP_EXTRACT sets `group`. On the native executor, keep a Databricks
            # REGEXP_SUBSTR (no `group`) as REGEXP_SUBSTR rather than rewriting it to
            # REGEXP_EXTRACT -- they are different functions. Everything else is unchanged.
            exp.RegexpExtract: lambda self, e: rename_func(
                "REGEXP_SUBSTR"
                if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
                and self.from_dialect == "databricks"
                and not e.args.get("group")
                else "REGEXP_EXTRACT"
            )(self, e),
            exp.RegexpLike: lambda self, e: self.func("REGEXP_LIKE", e.this, e.expression),
            # here I handled replacement arg carefully because, sometimes if replacement arg is not provided/extracted then it is getting None there overriding in E6
            exp.RegexpReplace: rename_func("REGEXP_REPLACE"),
            exp.RegexpSplit: split_sql,
            # exp.Select: select_sql,
            exp.Space: lambda self, e: self.func("SPACE", e.this)
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            and self.from_dialect == "databricks"
            else self.func("REPEAT", exp.Literal.string(" "), e.this),
            exp.Split: split_sql,
            exp.SplitPart: rename_func("SPLIT_PART"),
            exp.Stddev: rename_func("STDDEV"),
            exp.StddevPop: rename_func("STDDEV_POP"),
            exp.StrPosition: lambda self, e: self.func("INSTR", e.this, e.args.get("substr"))
            if os.getenv("E6_EXECUTOR_TYPE", "java").lower() == "native"
            and self.from_dialect == "databricks"
            and (e.meta.get("name") or "").upper() == "INSTR"
            else self.func("LOCATE", e.args.get("substr"), e.this, e.args.get("position")),
            exp.StrToDate: lambda self, e: self.func(
                "TO_DATE", e.this, add_single_quotes(self.convert_format_time(e))
            ),
            exp.StrToTime: to_timestamp_sql,
            exp.StrToUnix: to_unix_timestamp_sql,
            exp.StartsWith: rename_func("STARTS_WITH"),
            # exp.Struct: struct_sql,
            exp.Time: time_sql,
            exp.TimeToStr: format_date_sql,
            exp.TimeStrToTime: timestrtotime_sql,
            exp.TimeStrToDate: datestrtodate_sql,
            exp.TimeToUnix: to_unix_timestamp_sql,
            exp.Timestamp: lambda self, e: self.func("TIMESTAMP", e.this),
            exp.TimestampAdd: lambda self, e: self.func(
                "TIMESTAMP_ADD", unit_to_str(e), e.expression, e.this
            ),
            exp.TimestampDiff: timestamp_diff_sql,
            exp.TimestampTrunc: lambda self, e: self.func("DATE_TRUNC", unit_to_str(e), e.this),
            exp.ToChar: tochar_sql,
            # WE REMOVE ONLY WHITE SPACES IN TRIM FUNCTION
            exp.Trim: _trim_sql,
            exp.TryCast: lambda self, e: (
                self.sql(e.this)
                if HYBRID_MULTIDIALECT
                and self.from_dialect == "postgres"
                and e.is_type(exp.DataType.Type.JSONB)
                else self.func("TRY_CAST", f"{self.sql(e.this)} AS {self.sql(e.to)}")
            ),
            exp.TsOrDsAdd: lambda self, e: self.func(
                "DATE_ADD",
                unit_to_str(e),
                _to_int(e.expression),
                e.this,
            ),
            exp.TsOrDsDiff: lambda self, e: self.func(
                "DATE_DIFF",
                unit_to_str(e),
                e.expression,
                e.this,
            ),
            exp.TsOrDsToDate: TsOrDsToDate_sql,
            exp.UnixToTime: from_unixtime_sql,
            exp.UnixToStr: from_unixtime_sql,
            exp.VarMap: map_sql,
            exp.Upper: rename_func("UPPER"),
            exp.WeekOfYear: rename_func("WEEKOFYEAR"),
        }

        RESERVED_DATATYPE_KEYWORDS = {
            "bigint",
            "char",
            "character",
            "decimal",
            "double",
            "float",
            "int",
            "integer",
            "smallint",
            "string",
            "varchar",
            "variant",
            "boolean",
            "date",
            "datetime",
            "timestamp",
            "time",
            "binary",
            "json",
            "array",
            "map",
            "struct",
            "text",
            "tinyint",
            "location",
        }

        RESERVED_KEYWORDS = {
            "add",
            "all",
            "and",
            "as",
            "asc",
            "before",
            "between",
            "bigint",
            "call",
            "case",
            "char",
            "character",
            "continue",
            "convert",
            "cube",
            "current_date",
            "current_timestamp",
            "decimal",
            "dense_rank",
            "desc",
            "distinct",
            "div",
            "double",
            "else",
            "except",
            "exists",
            "false",
            "first_value",
            "float",
            "from",
            "group",
            "grouping",
            "having",
            "in",
            "index",
            "inner",
            "int",
            "integer",
            "intersect",
            "interval",
            "is",
            "join",
            "key",
            "keys",
            "lag",
            "last_value",
            "lead",
            "left",
            "like",
            "limit",
            "location",
            "localtime",
            "localtimestamp",
            "mod",
            "module",
            "not",
            "nth_value",
            "ntile",
            "null",
            "of",
            "on",
            "or",
            "order",
            "outer",
            "over",
            "partition",
            "percent_rank",
            "rank",
            "regexp",
            "return",
            "right",
            "rlike",
            "row",
            "row_number",
            "select",
            "smallint",
            "then",
            "true",
            "union",
            "unsigned",
            "update",
            "use",
            "values",
            "varchar",
            "when",
            "where",
            "while",
            "window",
            "with",
            "xor",
            "dense_rank",
            "except",
            "first_value",
            "grouping",
            "groups",
            "intersect",
            "json_table",
            "lag",
            "last_value",
            "lead",
            "nth_value",
            "ntile",
            "of",
            "over",
            "percent_rank",
            "rank",
            "row_number",
            "sunday",
            "monday",
            "tuesday",
            "wednesday",
            "thursday",
            "friday",
            "saturday",
            "variant",
        }

        UNSIGNED_TYPE_MAPPING = {
            exp.DataType.Type.UBIGINT: "BIGINT",
            exp.DataType.Type.UINT: "INT",
            exp.DataType.Type.UMEDIUMINT: "INT",
            exp.DataType.Type.USMALLINT: "INT",
            exp.DataType.Type.UTINYINT: "INT",
            exp.DataType.Type.UDECIMAL: "DECIMAL",
        }

        # Map generic data types to your dialect's specific data type names
        TYPE_MAPPING = {
            **UNSIGNED_TYPE_MAPPING,
            **CAST_SUPPORTED_TYPE_MAPPING,
            exp.DataType.Type.JSON: "JSON",
            exp.DataType.Type.STRUCT: "STRUCT",
            exp.DataType.Type.ARRAY: "ARRAY",
            exp.DataType.Type.BINARY: "VARBINARY",
        }
