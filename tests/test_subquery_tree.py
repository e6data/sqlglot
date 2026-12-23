import itertools
import json
import os
import re
import unittest
from unittest import mock

from apis.utils.subquery_tree import build_tree, reproduce, transpile_multidialect


class TestSubqueryTreeReproduce(unittest.TestCase):
    """The tree must rebuild the exact original query -- transpile relies on the
    subquery ``raw`` spans, so nothing may be lost going through the tree."""

    def assertRoundTrips(self, query):
        # reproduce(build_tree(q)) must equal q byte for byte.
        self.assertEqual(reproduce(build_tree(query)), query)

    def test_no_subquery(self):
        self.assertRoundTrips("SELECT a, b FROM t WHERE a > 1")

    def test_single_from_subquery(self):
        self.assertRoundTrips("SELECT x FROM (SELECT a AS x FROM t) AS s")

    def test_nested_subqueries(self):
        self.assertRoundTrips(
            "SELECT * FROM (SELECT * FROM (SELECT a FROM t) AS inner_q) AS outer_q"
        )

    def test_sibling_subqueries(self):
        self.assertRoundTrips("SELECT * FROM (SELECT 1 AS a) x, (SELECT 2 AS b) y")

    def test_join_subquery(self):
        self.assertRoundTrips("SELECT * FROM t JOIN (SELECT id FROM u) AS j ON t.id = j.id")

    def test_union_of_subqueries(self):
        self.assertRoundTrips(
            "SELECT a FROM (SELECT 1 AS a) x UNION ALL SELECT b FROM (SELECT 2 AS b) y"
        )

    def test_subquery_in_where_is_not_lost(self):
        # LiteParser skips WHERE, so this subquery is not isolated as a node -- but it
        # stays as body text, so the query still reproduces exactly.
        self.assertRoundTrips("SELECT a FROM t WHERE a IN (SELECT id FROM allowed)")

    def test_cte_body(self):
        self.assertRoundTrips("WITH c AS (SELECT a FROM t) SELECT * FROM c")

    def test_multidialect_backtick_custom_sql(self):
        # Postgres outer ("...") wrapping a Databricks inner (`...`), Tableau-style.
        self.assertRoundTrips('SELECT "col" FROM (SELECT `x`.`y` FROM `db`.`t`) "Custom SQL Query"')

    def test_whitespace_and_newlines_preserved(self):
        self.assertRoundTrips("SELECT   *\n  FROM (\n    SELECT  a\n    FROM t\n  ) AS s\n")

    def test_plain_table_between_subqueries(self):
        # A non-subquery table sits between two subqueries in the FROM.
        self.assertRoundTrips("SELECT * FROM (SELECT 1 AS a) x, plain_table t, (SELECT 2 AS b) y")

    def test_plain_content_before_between_and_after(self):
        # Plain columns, a real table, and modifiers surround the subqueries.
        self.assertRoundTrips(
            "SELECT r.x, r.y FROM real_table r "
            "JOIN (SELECT a FROM t1) s1 ON r.a = s1.a "
            "JOIN (SELECT b FROM t2) s2 ON r.b = s2.b "
            "WHERE r.x > 5 GROUP BY r.x, r.y"
        )

    def test_plain_table_joined_inside_subquery(self):
        # Non-subquery content interleaved with a subquery at a deeper level.
        self.assertRoundTrips(
            "SELECT * FROM (SELECT * FROM plain p " "JOIN (SELECT a FROM t) i ON p.id = i.a) AS o"
        )

    def test_subquery_only_in_the_middle(self):
        # Leading and trailing plain SQL, one subquery in the middle.
        self.assertRoundTrips("SELECT col1, col2, col3 FROM a, b, (SELECT id FROM c) mid, d, e")


class TestSubqueryTreeStructure(unittest.TestCase):
    """Spot-check labels and hierarchy so transpile can walk them."""

    def test_labels_and_nesting(self):
        root = build_tree("SELECT * FROM (SELECT * FROM (SELECT a FROM t) AS i) AS o")
        self.assertEqual(root.label, "ROOT")
        # One top-level subquery (o), which itself has one child (i).
        self.assertEqual(len(root.children), 1)
        outer = root.children[0]
        self.assertEqual(len(outer.children), 1)
        inner = outer.children[0]
        self.assertEqual(inner.children, [])
        # Every node's raw is a standalone parenthesized subquery.
        self.assertTrue(outer.raw.startswith("(") and outer.raw.endswith(")"))
        self.assertTrue(inner.raw.startswith("(") and inner.raw.endswith(")"))
        self.assertIn("SELECT a FROM t", inner.raw)

    def test_siblings_in_document_order(self):
        root = build_tree("SELECT * FROM (SELECT 1 AS a) x, (SELECT 2 AS b) y")
        self.assertEqual(len(root.children), 2)
        self.assertIn("a", root.children[0].raw)
        self.assertIn("b", root.children[1].raw)

    def test_join_condition_is_skipped(self):
        # A JOIN's ON / USING is not parsed, so a dialect-specific token there (a backtick)
        # neither fails the parse nor hides the subquery joined after it. LEFT(...) is a
        # function, not a join.
        for query in (
            "SELECT * FROM t JOIN u ON CAST(u.`x` AS INT) = t.id JOIN (SELECT id FROM v) j ON t.id = j.id",
            "SELECT * FROM t JOIN u ON COALESCE(u.`x`, 0) = t.id, (SELECT id FROM v) j",
            "SELECT * FROM t JOIN u USING (`x`) LEFT JOIN (SELECT id FROM v) j ON t.id = j.id",
            "SELECT * FROM t JOIN u ON LEFT(u.`x`, 2) = t.id LEFT JOIN (SELECT id FROM v) j ON 1 = 1",
        ):
            with self.subTest(query=query):
                root = build_tree(query)
                self.assertEqual(reproduce(root), query)
                self.assertEqual([c.raw for c in root.children], ["(SELECT id FROM v)"])

    def test_star_except_is_not_a_set_operation(self):
        # Databricks "* EXCEPT (cols)" sits in the SELECT list. It was read as the EXCEPT set
        # operation, so the parse failed ("Expecting )") before any region was transpiled. A
        # real EXCEPT between two queries is still a set operation.
        for query, children in (
            ("SELECT * EXCEPT(market), market AS network FROM t", []),
            (
                "SELECT a.* EXCEPT (x), b FROM t a JOIN (SELECT id FROM v) j ON a.id = j.id",
                ["(SELECT id FROM v)"],
            ),
            (
                "SELECT s.x FROM (SELECT * EXCEPT(market) FROM t) s",
                ["(SELECT * EXCEPT(market) FROM t)"],
            ),
            ("SELECT * FROM t EXCEPT SELECT * FROM (SELECT a FROM u) s", ["(SELECT a FROM u)"]),
            ("SELECT count(*) FROM t EXCEPT (SELECT 1)", ["(SELECT 1)"]),
        ):
            with self.subTest(query=query):
                root = build_tree(query)
                self.assertEqual(reproduce(root), query)
                self.assertEqual([c.raw for c in root.children], children)
        self.assertEqual(
            transpile_multidialect(
                "SELECT * EXCEPT(market), market AS network FROM t", pretty=False
            ),
            "SELECT * EXCEPT (market), market AS network FROM t",
        )
        # The Postgres outer stays Postgres: "network" is a column, not the string 'network'.
        self.assertEqual(
            transpile_multidialect(
                'select "network" from (SELECT * EXCEPT (market), market AS network FROM t '
                "WHERE `country` = 'UK') as \"_\"",
                pretty=False,
            ),
            'SELECT "network" FROM (SELECT * EXCEPT (market), market AS network FROM t '
            'WHERE "country" = \'UK\') AS "_"',
        )


class TestSubqueryTreeTrigger(unittest.TestCase):
    """SUBQUERY_TREE uses the tree for every query; SUBQUERY_TREE_MULTIDIALECT only when the
    planner sends the MULTIDIALECT flag."""

    def test_subquery_tree_triggers_the_tree(self):
        from fastapi.testclient import TestClient

        import converter_api

        client = TestClient(converter_api.app)
        for subquery_tree, tree_md, multidialect in itertools.product((False, True), repeat=3):
            with (
                self.subTest(subquery_tree=subquery_tree, md=tree_md, multidialect=multidialect),
                mock.patch.object(converter_api, "SUBQUERY_TREE", subquery_tree),
                mock.patch.object(converter_api, "SUBQUERY_TREE_MULTIDIALECT", tree_md),
                mock.patch.object(
                    converter_api, "subquery_tree_transpile", return_value="SELECT 1"
                ) as tree,
            ):
                client.post(
                    "/convert-query",
                    data={
                        "query": "SELECT 1",
                        "from_sql": "databricks",
                        "feature_flags": json.dumps({"MULTIDIALECT": multidialect}),
                    },
                )
                self.assertEqual(tree.called, subquery_tree or (tree_md and multidialect))

    def test_backtick_in_join_condition(self):
        # Without the MULTIDIALECT flag, a Databricks query with a backtick in a JOIN's ON
        # transpiles through the tree to the same e6 as the plain Databricks path.
        from fastapi.testclient import TestClient

        import converter_api

        client = TestClient(converter_api.app)
        query = "SELECT t.a FROM t JOIN u ON CAST(u.`x` AS INT) = t.id"
        outputs = []
        for subquery_tree in (False, True):
            with mock.patch.object(converter_api, "SUBQUERY_TREE", subquery_tree):
                response = client.post(
                    "/convert-query",
                    data={
                        "query": query,
                        "from_sql": "databricks",
                        "feature_flags": json.dumps({"PRETTY_PRINT": False}),
                    },
                )
            outputs.append(response.json().get("converted_query"))
        self.assertEqual(outputs[1], 'SELECT t.a FROM t JOIN u ON CAST(u."x" AS INT) = t.id')
        self.assertEqual(outputs[1], outputs[0])

    def test_tableau_escape_strings_without_samsung_flag(self):
        # A Samsung Tableau query whose parameter arrived as E'...\n' goes through the subquery
        # tree with SUBQUERY_TREE + STRIP_E_STRING_PREFIX + STRIP_STRING_NEWLINES, no
        # SAMSUNG_TABLEAU_DASHBOARD. The flags are read at import, so this runs in a subprocess.
        import os
        import subprocess
        import sys
        from pathlib import Path

        query = (
            'SELECT "Custom SQL Query"."du_id" AS "du_id" FROM (SELECT * FROM `dlt`.`w`.`t` '
            "WHERE (E'VZ_1,\\nVZ_2' = 'All' OR GNODEB_ID IN (SELECT trim(v) AS GNODEB_ID "
            "FROM (SELECT explode(split(E'VZ_1,\\nVZ_2', ',')) AS v) g))) \"Custom SQL Query\""
        )
        code = (
            "import json, logging, sys\n"
            "logging.disable(logging.CRITICAL)\n"
            "from fastapi.testclient import TestClient\n"
            "import converter_api\n"
            "r = TestClient(converter_api.app).post('/convert-query', data={'query': sys.argv[1], "
            "'from_sql': 'postgres', 'feature_flags': json.dumps({'PRETTY_PRINT': False})})\n"
            "print(r.json()['converted_query'])\n"
        )
        env = {
            **{k: v for k, v in os.environ.items() if k != "SAMSUNG_TABLEAU_DASHBOARD"},
            "SUBQUERY_TREE": "true",
            "STRIP_E_STRING_PREFIX": "true",
            "STRIP_STRING_NEWLINES": "true",
        }
        result = subprocess.run(
            [sys.executable, "-c", code, query],
            capture_output=True,
            text=True,
            env=env,
            cwd=Path(__file__).parents[1],
        )
        # (importing converter_api prints a storage-client banner first, so take the last line)
        self.assertEqual(
            result.stdout.splitlines()[-1] if result.stdout else result.stderr,
            'SELECT "Custom SQL Query"."du_id" AS "du_id" FROM (SELECT * FROM "dlt"."w"."t" '
            "WHERE ('VZ_1,VZ_2' = 'All' OR GNODEB_ID IN (SELECT TRIM(v) AS GNODEB_ID "
            "FROM (SELECT EXPLODE(SPLIT('VZ_1,VZ_2', ',')) AS v) AS \"g\"))) AS \"Custom SQL Query\"",
        )

    def test_tableau_escape_strings_in_postgres_region(self):
        # Without backticks the Custom SQL region parses as Postgres, so its E'...\n' parameter
        # must come out quoted and without the newline under SUBQUERY_TREE, or
        # SUBQUERY_TREE_MULTIDIALECT with the MULTIDIALECT feature flag. The flags are read at
        # import, so each case runs in a subprocess.
        import os
        import subprocess
        import sys
        from pathlib import Path

        query = (
            'SELECT "Custom SQL Query"."du_id" AS "du_id" FROM (SELECT * FROM dlt.w.t '
            "WHERE (E'VZ_1,VZ_2\\n' = 'All' OR du_id IN (SELECT trim(v) AS du_id "
            "FROM (SELECT explode(split(E'VZ_1,VZ_2\\n', ',')) AS v) g))) \"Custom SQL Query\""
        )
        code = (
            "import json, logging, sys\n"
            "logging.disable(logging.CRITICAL)\n"
            "from fastapi.testclient import TestClient\n"
            "import converter_api\n"
            "r = TestClient(converter_api.app).post('/convert-query', data={'query': sys.argv[1], "
            "'from_sql': 'postgres', 'feature_flags': json.dumps({'PRETTY_PRINT': False, "
            "'MULTIDIALECT': sys.argv[2] == '1'})})\n"
            "print(r.json()['converted_query'])\n"
        )
        for flag, multidialect in (("SUBQUERY_TREE", "0"), ("SUBQUERY_TREE_MULTIDIALECT", "1")):
            env = {
                **{k: v for k, v in os.environ.items() if k != "SAMSUNG_TABLEAU_DASHBOARD"},
                flag: "true",
                "STRIP_E_STRING_PREFIX": "true",
                "STRIP_STRING_NEWLINES": "true",
            }
            result = subprocess.run(
                [sys.executable, "-c", code, query, multidialect],
                capture_output=True,
                text=True,
                env=env,
                cwd=Path(__file__).parents[1],
            )
            with self.subTest(flag=flag):
                self.assertEqual(
                    result.stdout.splitlines()[-1] if result.stdout else result.stderr,
                    'SELECT "Custom SQL Query"."du_id" AS "du_id" FROM (SELECT * FROM dlt.w.t '
                    "WHERE ('VZ_1,VZ_2' = 'All' OR du_id IN (SELECT TRIM(v) AS du_id "
                    "FROM (SELECT EXPLODE(SPLIT('VZ_1,VZ_2', ',')) AS v) AS \"g\"))) "
                    'AS "Custom SQL Query"',
                )

    def test_backslash_escaped_quote(self):
        # A backslash-escaped quote must not end a string early when the tree finds the
        # subqueries: a Databricks 'O\'Brien' and a Tableau E'O\'Brien' both convert. The
        # E'...' flags are read at import, so the Tableau case runs in a subprocess.
        import os
        import subprocess
        import sys
        from pathlib import Path

        from fastapi.testclient import TestClient

        import converter_api

        with mock.patch.object(converter_api, "SUBQUERY_TREE", True):
            response = TestClient(converter_api.app).post(
                "/convert-query",
                data={
                    "query": r"SELECT a FROM (SELECT * FROM t WHERE name = 'O\'Brien') x",
                    "from_sql": "databricks",
                    "feature_flags": json.dumps({"PRETTY_PRINT": False}),
                },
            )
        self.assertEqual(
            response.json().get("converted_query"),
            r"""SELECT a FROM (SELECT * FROM t WHERE "name" = 'O\'Brien') AS x""",
        )

        code = (
            "import logging, sys\n"
            "logging.disable(logging.CRITICAL)\n"
            "from fastapi.testclient import TestClient\n"
            "import converter_api\n"
            "r = TestClient(converter_api.app).post('/convert-query', data={'query': sys.argv[1], "
            "'from_sql': 'postgres', 'feature_flags': '{\"PRETTY_PRINT\": false}'})\n"
            "print(r.json()['converted_query'])\n"
        )
        env = {
            **{k: v for k, v in os.environ.items() if k != "SAMSUNG_TABLEAU_DASHBOARD"},
            "SUBQUERY_TREE": "true",
            "STRIP_E_STRING_PREFIX": "true",
        }
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                code,
                r"""SELECT "q"."a" AS "a" FROM (SELECT * FROM t WHERE name = E'O\'Brien') "q\"""",
            ],
            capture_output=True,
            text=True,
            env=env,
            cwd=Path(__file__).parents[1],
        )
        self.assertEqual(
            result.stdout.splitlines()[-1] if result.stdout else result.stderr,
            r"""SELECT "q"."a" AS "a" FROM (SELECT * FROM t WHERE "name" = 'O\'Brien') AS "q\"""",
        )

    def test_databricks_double_quoted_format(self):
        # at the root, in a subquery and in a CTE (part of the root), on every multidialect path
        from fastapi.testclient import TestClient

        import converter_api

        fn = 'from_unixtime(x, "yyyy-MM-dd")'
        queries = (
            f"SELECT {fn} AS d FROM t",
            f"SELECT s.d FROM (SELECT {fn} AS d FROM t) AS s",
            f'SELECT "Custom SQL Query"."d" FROM (SELECT {fn} AS d FROM t) AS "Custom SQL Query"',
            f"WITH q AS (SELECT {fn} AS d FROM t) SELECT d FROM q",
        )
        for flag in ("SUBQUERY_TREE_MULTIDIALECT", "SUBQUERY_TREE", None):
            for query in queries:
                with (
                    self.subTest(flag=flag, query=query),
                    mock.patch.dict("os.environ", {"E6_EXECUTOR_TYPE": "native"}),
                    mock.patch.object(converter_api, flag or "SUBQUERY_TREE", bool(flag)),
                ):
                    response = TestClient(converter_api.app).post(
                        "/convert-query",
                        data={
                            "query": query,
                            "from_sql": "postgres",
                            "feature_flags": json.dumps(
                                {"PRETTY_PRINT": False, "MULTIDIALECT": True}
                            ),
                        },
                    )
                    self.assertEqual(
                        response.json().get("converted_query"),
                        query.replace(fn, "FORMAT_TIMESTAMP(FROM_UNIXTIME(x), 'y-MM-dd')"),
                    )

    def test_databricks_double_quoted_strings(self):
        # A Databricks "..." in a value slot (IN, LIKE, RLIKE, comparison right side, BETWEEN,
        # CASE THEN/ELSE, array_contains) read as Postgres is a string, on every multidialect path.
        # A SELECT item, function argument, comparison left side, qualified, subquery or IN-field
        # "..." stays a column, and so does every "..." in a query that quotes a Postgres-only
        # name (FROM "t", t."c", "k1" = "k2") or when INNER_DIALECT is snowflake. A quoted SELECT
        # item or function argument does not make the query Postgres. A query quoting nothing but
        # THEN/ELSE values is read as Databricks: strings. The request is the planner's with
        # ENABLE_MULTIDIALECT_TRANSPILE on for a PG-gateway (Qlik) query.
        from fastapi.testclient import TestClient

        import converter_api

        cond = 'c NOT IN ("Robot", "Robot Mobile") AND u LIKE "%instagram%"'
        e6_cond = "NOT \"c\" IN ('Robot', 'Robot Mobile') AND u LIKE '%instagram%'"
        columns = 'SELECT a FROM t WHERE "a" IN (1, 2) AND x IN (t."c") AND "b" IN (SELECT "b" FROM u) AND x LIKE t."p"'
        values = (
            'SELECT CASE WHEN x > 1 THEN "New" ELSE "Refreshed" END AS s FROM t WHERE m = "UK" AND '
            'd BETWEEN "a" AND "b" AND u RLIKE "i.*" AND ARRAY_CONTAINS(p, "nyt-audio")'
        )
        cn_columns = (
            'SELECT "brand_key", COUNT(DISTINCT "user"), DATE_TRUNC(\'MONTH\', "day") AS "m" '
            'FROM t WHERE "day" >= \'2024-01-01\' AND x = t."c"'
        )
        cases = (
            ("databricks", f"SELECT a FROM t WHERE {cond}", f"SELECT a FROM t WHERE {e6_cond}"),
            (
                "databricks",
                f"SELECT s.a FROM (SELECT a FROM t WHERE {cond}) AS s",
                f"SELECT s.a FROM (SELECT a FROM t WHERE {e6_cond}) AS s",
            ),
            (
                "databricks",
                f"WITH q AS (SELECT a FROM t WHERE {cond}) SELECT a FROM q",
                f"WITH q AS (SELECT a FROM t WHERE {e6_cond}) SELECT a FROM q",
            ),
            ("databricks", columns, columns),
            (
                "databricks",
                values,
                "SELECT CASE WHEN x > 1 THEN 'New' ELSE 'Refreshed' END AS s FROM t WHERE \"m\" = 'UK' "
                "AND d BETWEEN 'a' AND 'b' AND REGEXP_LIKE(u, 'i.*') AND ARRAY_CONTAINS(p, 'nyt-audio')",
            ),
            ("databricks", cn_columns, cn_columns),
            # Postgres SQL quoting names: every "..." stays a column.
            *(
                ("databricks", query, query)
                for query in (
                    'SELECT * FROM t1 JOIN t2 ON "k1" = "k2"',
                    'SELECT * FROM t WHERE "a" = "b"',
                    'SELECT CASE WHEN "x" > 0 THEN "col_a" ELSE "col_b" END FROM t',
                    'SELECT a FROM "t" WHERE x = "b"',
                    'SELECT a FROM t WHERE t."c" = "b"',
                )
            ),
            # A quoted SELECT item or function argument stays a column but leaves the values
            # strings.
            (
                "databricks",
                'SELECT "id", COALESCE(brand, "NA") FROM t WHERE x IN ("Robot") AND market = "UK"',
                "SELECT \"id\", COALESCE(brand, \"NA\") FROM t WHERE x IN ('Robot') AND market = 'UK'",
            ),
            (
                "databricks",
                'SELECT CASE WHEN x > 0 THEN "col_a" ELSE "col_b" END FROM t',
                "SELECT CASE WHEN x > 0 THEN 'col_a' ELSE 'col_b' END FROM t",
            ),
            (
                "snowflake",
                f"SELECT a FROM t WHERE {cond}",
                'SELECT a FROM t WHERE NOT "c" IN ("Robot", "Robot Mobile") AND u LIKE "%instagram%"',
            ),
        )
        for flag in ("SUBQUERY_TREE_MULTIDIALECT", "SUBQUERY_TREE", None):
            for inner_dialect, query, expected in cases:
                with (
                    self.subTest(flag=flag, inner_dialect=inner_dialect, query=query),
                    mock.patch.object(converter_api, flag or "SUBQUERY_TREE", bool(flag)),
                ):
                    response = TestClient(converter_api.app).post(
                        "/convert-query",
                        data={
                            "query": query,
                            "from_sql": "postgres",
                            "feature_flags": json.dumps(
                                {
                                    "PRETTY_PRINT": False,
                                    "MULTIDIALECT": True,
                                    "INNER_DIALECT": inner_dialect,
                                }
                            ),
                        },
                    )
                    self.assertEqual(response.json().get("converted_query"), expected)

    def test_rlike_function_read_as_postgres(self):
        # RLIKE(a, b) is a function in Databricks and Snowflake, not in Postgres: a region read as
        # Postgres kept it as an unknown function and e6 rejected it ("No match found for function
        # signature RLIKE"). The e6 generator writes it as REGEXP_LIKE on every multidialect path,
        # at the root, in a subquery and in a CTE. A schema-qualified rlike() is left alone. The
        # request is the planner's with ENABLE_MULTIDIALECT_TRANSPILE on for a PG-gateway (Qlik)
        # query.
        from fastapi.testclient import TestClient

        import converter_api

        cond = "NOT RLIKE(LOWER(ua), '.*(bot|crawl).*') AND x = 1"
        e6_cond = "NOT REGEXP_LIKE(LOWER(ua), '.*(bot|crawl).*') AND x = 1"
        cases = (
            ("databricks", f"SELECT a FROM t WHERE {cond}", f"SELECT a FROM t WHERE {e6_cond}"),
            (
                "databricks",
                f"SELECT s.a FROM (SELECT a FROM t WHERE {cond}) AS s",
                f"SELECT s.a FROM (SELECT a FROM t WHERE {e6_cond}) AS s",
            ),
            (
                "databricks",
                f"WITH q AS (SELECT a FROM t WHERE {cond}) SELECT a FROM q",
                f"WITH q AS (SELECT a FROM t WHERE {e6_cond}) SELECT a FROM q",
            ),
            (
                "databricks",
                "SELECT CASE WHEN rlike(u, '^http') THEN 1 ELSE 0 END AS f FROM t",
                "SELECT CASE WHEN REGEXP_LIKE(u, '^http') THEN 1 ELSE 0 END AS f FROM t",
            ),
            (
                "snowflake",
                f"SELECT a FROM t WHERE {cond}",
                f"SELECT a FROM t WHERE {e6_cond}",
            ),
            (
                "databricks",
                "SELECT a FROM t WHERE u RLIKE '^http'",
                "SELECT a FROM t WHERE REGEXP_LIKE(u, '^http')",
            ),
            (
                "databricks",
                "SELECT a FROM t WHERE REGEXP_LIKE(u, '^http')",
                "SELECT a FROM t WHERE REGEXP_LIKE(u, '^http')",
            ),
            (
                "databricks",
                "SELECT a FROM t WHERE s.rlike(u, '^http')",
                "SELECT a FROM t WHERE s.rlike(u, '^http')",
            ),
        )
        for flag in ("SUBQUERY_TREE_MULTIDIALECT", "SUBQUERY_TREE", None):
            for inner_dialect, query, expected in cases:
                with (
                    self.subTest(flag=flag, inner_dialect=inner_dialect, query=query),
                    mock.patch.object(converter_api, flag or "SUBQUERY_TREE", bool(flag)),
                ):
                    response = TestClient(converter_api.app).post(
                        "/convert-query",
                        data={
                            "query": query,
                            "from_sql": "postgres",
                            "feature_flags": json.dumps(
                                {
                                    "PRETTY_PRINT": False,
                                    "MULTIDIALECT": True,
                                    "INNER_DIALECT": inner_dialect,
                                }
                            ),
                        },
                    )
                    self.assertEqual(response.json().get("converted_query"), expected)

    def test_pg_gateway_array_subscript(self):
        # The request the planner sends for a PG gateway query when ENABLE_MULTIDIALECT_TRANSPILE
        # is on (TranspilerService.transpileQuery). The UI sends from_sql=databricks without
        # MULTIDIALECT, so it never takes this path and is no check of it. A Databricks col[n] is
        # 0-based, so it is ELEMENT_AT(col, n + 1) whether its region is read as Postgres or, with
        # a backtick, as Databricks. SPLIT(...)[n] is shifted once; element_at, try_element_at,
        # map keys and computed indexes are kept. Last, CN's GAM ad delivery dashboard.
        from fastapi.testclient import TestClient

        import converter_api

        cases = (
            (
                "SELECT parentpath[0], parentpath[1].adunitcode, parentpath[2] FROM t",
                "SELECT ELEMENT_AT(parentpath, 1), ELEMENT_AT(parentpath, 2).adunitcode, "
                "ELEMENT_AT(parentpath, 3) FROM t",
            ),
            (
                "SELECT SUM(CASE WHEN cardinality(parentpath) > 1 AND "
                "CONTAINS(parentpath[1].adunitcode, '.native') THEN 1 ELSE 0 END) FROM t",
                "SELECT SUM(CASE WHEN CARDINALITY(parentpath) > 1 AND "
                "CONTAINS_SUBSTR(ELEMENT_AT(parentpath, 2).adunitcode, '.native') THEN 1 ELSE 0 END) "
                "FROM t",
            ),
            (
                "SELECT try_element_at(split(lower(parentpath[1].adunitcode), '[.]'), 2), "
                "split(code, '/')[1] FROM t",
                "SELECT TRY_ELEMENT_AT(SPLIT(LOWER(ELEMENT_AT(parentpath, 2).adunitcode), '[.]'), 2), "
                "ELEMENT_AT(SPLIT(code, '/'), 2) FROM t",
            ),
            (
                "SELECT element_at(parentpath, 2), try_element_at(parentpath, 2), tags['k'], "
                "a[i + 1] FROM t",
                "SELECT ELEMENT_AT(parentpath, 2), TRY_ELEMENT_AT(parentpath, 2), "
                "ELEMENT_AT(tags, 'k'), ELEMENT_AT(a, i + 1) FROM t",
            ),
            ("SELECT a[0][2] FROM t", "SELECT ELEMENT_AT(ELEMENT_AT(a, 1), 3) FROM t"),
            (
                "SELECT s.x FROM (SELECT parentpath[1] AS x FROM t) AS s",
                "SELECT s.x FROM (SELECT ELEMENT_AT(parentpath, 2) AS x FROM t) AS s",
            ),
            (
                "WITH c AS (SELECT parentpath[1] AS x FROM t) SELECT x FROM c",
                'WITH "c" AS (SELECT ELEMENT_AT(parentpath, 2) AS x FROM t) SELECT x FROM "c"',
            ),
            (
                "SELECT parentpath[1], `code` FROM t",
                'SELECT ELEMENT_AT(parentpath, 2), "code" FROM t',
            ),
            (
                'SELECT "s"."x" FROM (SELECT parentpath[1] AS x, `code` FROM t) AS "s"',
                'SELECT "s"."x" FROM (SELECT ELEMENT_AT(parentpath, 2) AS x, "code" FROM t) AS "s"',
            ),
        )
        with open(
            os.path.join(os.path.dirname(__file__), "fixtures", "cn_gam_ad_delivery_summary.sql")
        ) as f:
            gam = f.read()

        def convert(query):
            response = TestClient(converter_api.app).post(
                "/convert-query",
                data={
                    "query": query,
                    "from_sql": "postgres",
                    "feature_flags": json.dumps(
                        {
                            "USE_TWO_PHASE_QUALIFICATION_SCHEME": False,
                            "SKIP_E6_TRANSPILATION": False,
                            "MULTIDIALECT": True,
                            "INNER_DIALECT": "databricks",
                            "PRETTY_PRINT": False,
                        }
                    ),
                },
            )
            return response.json().get("converted_query")

        for flag in ("SUBQUERY_TREE_MULTIDIALECT", "SUBQUERY_TREE"):
            with mock.patch.object(converter_api, flag, True):
                for query, expected in cases:
                    with self.subTest(flag=flag, query=query):
                        self.assertEqual(convert(query), expected)
                with self.subTest(flag=flag, query="CN GAM ad delivery dashboard"):
                    e6 = convert(gam)
                    self.assertIn("* EXCEPT (market)", e6)
                    # The CASE's parentpath[1], parentpath[2], then twelve parentpath[1] in the joins.
                    self.assertEqual(
                        re.findall(r"ELEMENT_AT\(parentpath, (\d+)\)", e6), ["2", "3"] + ["2"] * 12
                    )

    def test_inner_dialect_matches_split_path(self):
        # A region that fails the Postgres parse is read as INNER_DIALECT, as in split_pg_outer.
        from fastapi.testclient import TestClient

        import converter_api

        client = TestClient(converter_api.app)
        query = 'SELECT "$Table"."v" AS "v" FROM (SELECT a::VARIANT:b::STRING AS v FROM t) "$Table"'
        flags = {"PRETTY_PRINT": False, "MULTIDIALECT": True, "INNER_DIALECT": "snowflake"}
        outputs = []
        for subquery_tree in (False, True):
            with mock.patch.object(converter_api, "SUBQUERY_TREE", subquery_tree):
                response = client.post(
                    "/convert-query",
                    data={
                        "query": query,
                        "from_sql": "snowflake",
                        "feature_flags": json.dumps(flags),
                    },
                )
            outputs.append(response.json().get("converted_query"))
        self.assertEqual(
            outputs[1],
            'SELECT "$Table"."v" AS "v" FROM (SELECT CAST(JSON_EXTRACT(CAST(a AS VARIANT), '
            "'$.b') AS VARCHAR) AS v FROM t) AS \"$Table\"",
        )
        self.assertEqual(outputs[1], outputs[0])

    def test_gc_reenabled_and_logs_bounded(self):
        # The GC is paused only for the request, even when the transpile raises.
        import gc

        from fastapi.testclient import TestClient

        import converter_api
        from log_collector import log_records

        client = TestClient(converter_api.app, raise_server_exceptions=False)
        for side_effect in (None, RuntimeError("boom")):
            with (
                self.subTest(side_effect=side_effect),
                mock.patch.object(converter_api, "SUBQUERY_TREE", True),
                mock.patch.object(
                    converter_api,
                    "subquery_tree_transpile",
                    return_value="SELECT 1",
                    side_effect=side_effect,
                ),
            ):
                client.post("/convert-query", data={"query": "SELECT 1", "from_sql": "postgres"})
                self.assertTrue(gc.isenabled())
        self.assertEqual(log_records.maxlen, 1000)


if __name__ == "__main__":
    unittest.main()
