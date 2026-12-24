import os

from sqlglot import parse_one
from tests.dialects.test_dialect import Validator


class TestE6(Validator):
    maxDiff = None
    dialect = "e6"

    def test_unbase64(self):
        self.validate_all(
            "SELECT UNBASE64(encoded)",
            read={
                "databricks": "SELECT unbase64(encoded)",
                "spark": "SELECT unbase64(encoded)",
                "bigquery": "SELECT FROM_BASE64(encoded)",
            },
            write={
                "databricks": "SELECT UNBASE64(encoded)",
                "spark": "SELECT UNBASE64(encoded)",
            },
        )
        self.validate_all(
            "SELECT AES_DECRYPT(COALESCE(UNBASE64(encoded), UNBASE64(fallback)), UNBASE64(crypto_key))",
            read={
                "databricks": "SELECT aes_decrypt(coalesce(unbase64(encoded), unbase64(fallback)), unbase64(crypto_key))",
            },
        )
        self.validate_identity("SELECT UNBASE64('')")
        self.validate_identity("SELECT UNBASE64(NULL)")

    def test_E6(self):
        self.validate_all(
            'SELECT status_change_event:"location" FROM silver_postgres_v2.dms.delivery',
            read={
                "databricks": "select status_change_event:location from silver_postgres_v2.dms.delivery"
            },
        )

        # E6's colon-path grammar rejects a bare reserved word after ':' (e.g. LIMIT / ORDER /
        # FROM), so those keys must be double-quoted; non-reserved keys stay bare.
        self.validate_all(
            'SELECT properties:"limit" FROM source',
            read={"databricks": "SELECT properties:limit FROM source"},
        )
        self.validate_all(
            'SELECT properties:"order" FROM source',
            read={"databricks": "SELECT properties:order FROM source"},
        )
        self.validate_all(
            "SELECT properties:geojson FROM source",
            read={"databricks": "SELECT properties:geojson FROM source"},
        )

        self.validate_all(
            "SELECT FIRST_VALUE(zone) AS zone FROM filtered_zones",
            read={"databricks": "SELECT FIRST(zone) AS zone FROM filtered_zones"},
        )

        # SPLIT(...)[i] is 0-based in Databricks, so it becomes the 1-based ELEMENT_AT(..., i + 1).
        # A bare bracket is wrong on the native executor, which reads a transpiled bracket as
        # already 1-based: SPLIT('2x Platinum', 'x')[1] would return '2', not ' Platinum'.
        self.validate_all(
            "SELECT ELEMENT_AT(SPLIT(description, 'x'), 2) FROM t",
            read={"databricks": "SELECT split(description, 'x')[1] FROM t"},
        )
        self.validate_all(
            "SELECT store_name, sku_id, TRIM(ELEMENT_AT(SPLIT(cause, ':'), 1)) AS dispersion_cause FROM gold.control_tower.inventory_dispersion_loss_tree LATERAL VIEW EXPLODE(SPLIT(dispersion_cause_txn, ',')) AS cause WHERE dispersion_cause_txn IS NOT NULL",
            read={
                "databricks": "SELECT store_name, sku_id, TRIM(SPLIT(cause, ':') [0]) AS dispersion_cause FROM gold.control_tower.inventory_dispersion_loss_tree LATERAL VIEW explode(SPLIT(dispersion_cause_txn, ',')) AS cause WHERE dispersion_cause_txn IS NOT NULL"
            },
        )

        # SPLIT is a Databricks/Spark 0-based array function. In the multidialect flow the
        # postgres outer region parses a 0-based SPLIT(x, d)[0] with postgres 1-based array
        # semantics; without the guard e6 emits ELEMENT_AT(SPLIT(...), 0), an out-of-range
        # index the engine rejects ("element_at index must be > 0 or < 0, got 0"). Shift the
        # author's 0-based index to ELEMENT_AT's 1-based one, as the databricks reader does.
        self.validate_all(
            "SELECT LENGTH(ELEMENT_AT(SPLIT(fm.entity_id, '~'), 1)) + 2 AS content_age FROM t AS fm",
            read={
                "postgres": "SELECT LENGTH(SPLIT(fm.entity_id, '~')[0]) + 2 AS content_age FROM t fm"
            },
        )
        self.validate_all(
            "SELECT ELEMENT_AT(SPLIT(fm.entity_id, '~'), 3) AS x FROM t AS fm",
            read={"postgres": "SELECT SPLIT(fm.entity_id, '~')[2] AS x FROM t fm"},
        )
        # Any other Databricks col[n] read by the postgres reader is 0-based too.
        self.validate_all(
            "SELECT ELEMENT_AT(parentpath, 2), ELEMENT_AT(ELEMENT_AT(a, 1), 3), ELEMENT_AT(m, 'k'), ELEMENT_AT(a, i + 1) FROM t",
            read={
                "postgres": "SELECT parentpath[1], a[0][2], m['k'], a[i + 1] FROM t",
                "databricks": "SELECT parentpath[1], a[0][2], m['k'], a[i + 1] FROM t",
            },
        )

        # A plain "LATERAL (subquery)" is a standard SQL correlated derived table, not a
        # Spark "LATERAL VIEW <generator>" -- it must emit plain LATERAL, never the invalid
        # "LATERAL VIEW (subquery)". Both LEFT JOIN LATERAL and comma/CROSS LATERAL forms.
        self.validate_all(
            "SELECT * FROM t1 LEFT JOIN LATERAL (SELECT x FROM t2 WHERE t2.a = t1.a) AS s ON TRUE",
            read={
                "databricks": "SELECT * FROM t1 LEFT JOIN LATERAL (SELECT x FROM t2 WHERE t2.a = t1.a) s ON TRUE"
            },
        )
        self.validate_all(
            "SELECT * FROM t1 CROSS JOIN LATERAL (SELECT x FROM t2 WHERE t2.a = t1.a) AS s",
            read={"databricks": "SELECT * FROM t1, LATERAL (SELECT x FROM t2 WHERE t2.a = t1.a) s"},
        )

        self.validate_all(
            "SELECT TRIM(v) AS du_id FROM (SELECT EXPLODE(SPLIT('VZ_05690013012,VZ_05690013048', ',')) AS v) AS g",
            read={
                "postgres": "SELECT TRIM(v) AS du_id FROM (SELECT UNNEST(REGEXP_SPLIT_TO_ARRAY('VZ_05690013012,VZ_05690013048', ',')) AS v) AS g"
            },
        )

        self.validate_all(
            "SELECT CONVERT_TIMEZONE('America/Los_Angeles', CAST('2022-11-01 09:08:07.321' AS TIMESTAMP))",
            read={
                "snowflake": "Select convert_timezone('America/Los_Angeles', '2022-11-01 09:08:07.321' ::TIMESTAMP)",
                "databricks": "Select convert_timezone('America/Los_Angeles', '2022-11-01 09:08:07.321' ::TIMESTAMP)",
            },
        )

        self.validate_all(
            "SELECT CAST(DATETIME(datetime_date_718, 'Asia/Calcutta') AS DATE) IS NOT NULL",
            read={
                "athena": "SELECT cast(datetime_date_718 AT TIME ZONE 'Asia/Calcutta' as date) is not null",
            },
        )

        self.validate_all(
            "NVL(x, y, z)",
            read={
                "spark": "NVL(x,y,z)",
                "snowflake": "NVL(x,y,z)",
            },
            write={
                "snowflake": "NVL(x, y, z)",
                "spark": "NVL(x, y, z)",
            },
        )

        # self.validate_all(
        #     "SELECT r.* EXCEPT (_____dp_update_ts) FROM gold.ops.slp_fcc_gains_and_reasons AS r",
        #     read={
        #         "databricks": "select r.* except (r._____dp_update_ts) from gold.ops.slp_fcc_gains_and_reasons as r"
        #     },
        # )

        self.validate_all(
            "SELECT REDUCE(ARRAY[1, 2, 3], 0, (acc, x) -> acc + x)",
            read={
                "databricks": "SELECT REDUCE(ARRAY(1, 2, 3), 0, (acc, x) -> acc + x)",
                "snowflake": "SELECT REDUCE(ARRAY(1, 2, 3), 0, (acc, x) -> acc + x)",
                "athena": "SELECT REDUCE(ARRAY(1, 2, 3), 0, (acc, x) -> acc + x)",
            },
        )

        self.validate_all(
            "SELECT ARRAY_CONCAT(ARRAY[1, 2], ARRAY[3, 4])",
            read={
                "snowflake": "SELECT ARRAY_CAT(ARRAY_CONSTRUCT(1, 2), ARRAY_CONSTRUCT(3, 4))",
            },
        )

        self.validate_all(
            "SELECT TYPEOF('hello')",
            read={
                "databricks": "SELECT TYPEOF('hello');",
                "spark": "SELECT TYPEOF('hello');",
                "spark2": "SELECT TYPEOF('hello');",
                "snowflake": "SELECT TYPEOF('hello');",
            },
        )
        self.validate_all(
            "SELECT ARRAY_INTERSECT(ARRAY[1, 2, 3], ARRAY[1, 3, 3, 5])",
            read={
                "databricks": "SELECT ARRAY_INTERSECT(ARRAY(1, 2, 3), ARRAY(1, 3, 3, 5))",
                "athena": "SELECT ARRAY_INTERSECT(ARRAY(1, 2, 3), ARRAY(1, 3, 3, 5))",
                "trino": "SELECT ARRAY_INTERSECT(ARRAY(1, 2, 3), ARRAY(1, 3, 3, 5))",
                "snowflake": "SELECT ARRAY_INTERSECT(ARRAY(1, 2, 3), ARRAY(1, 3, 3, 5))",
            },
        )

        # e6 implements SORT_ARRAY with Spark's null order on both executors. ARRAY_SORT's boolean
        # form puts nulls on the other side, and the native executor's ARRAY_SORT only takes a
        # comparator.
        self.validate_all(
            "SELECT SORT_ARRAY(col) FROM table",
            read={
                "databricks": "SELECT SORT_ARRAY(col) FROM table",
                "spark": "SELECT SORT_ARRAY(col) FROM table",
                "hive": "SELECT SORT_ARRAY(col) FROM table",
            },
        )
        self.validate_all(
            "SELECT SORT_ARRAY(col, FALSE) FROM table",
            read={
                "databricks": "SELECT SORT_ARRAY(col, false) FROM table",
                "spark": "SELECT SORT_ARRAY(col, false) FROM table",
            },
        )
        self.validate_all(
            "SELECT ARRAY_SORT(col, (l, r) -> 0) FROM table",
            read={
                "databricks": "SELECT ARRAY_SORT(col, (l, r) -> 0) FROM table",
            },
        )

        # Concat in dbr can accept many datatypes of args, but we map it to array_concat if type is of array. So we decided to put it as it is.
        self.validate_all(
            "SELECT CONCAT(TRANSFORM(ARRAY[1, 2], x -> x * 10), ARRAY[30, 40])",
            read={
                "databricks": "SELECT concat(transform(array(1, 2), x -> x * 10), array(30, 40))",
            },
        )

        self.validate_all(
            'SELECT SUM(CASE WHEN week_Day = 7 THEN a END) AS "Saturday"',
            read={"databricks": "SELECT sum(case when week_Day = 7 then a end) as Saturday"},
        )

        self.validate_all(
            "POWER(x, 2)",
            read={
                "bigquery": "POWER(x, 2)",
                "clickhouse": "POWER(x, 2)",
                "databricks": "POWER(x, 2)",
                "drill": "POW(x, 2)",
                "duckdb": "POWER(x, 2)",
                "hive": "POWER(x, 2)",
                "mysql": "POWER(x, 2)",
                "oracle": "POWER(x, 2)",
                "postgres": "x ^ 2",
                "presto": "POWER(x, 2)",
                "redshift": "POWER(x, 2)",
                "snowflake": "POWER(x, 2)",
                "spark": "POWER(x, 2)",
                "sqlite": "POWER(x, 2)",
                "starrocks": "POWER(x, 2)",
                "teradata": "x ** 2",
                "trino": "POWER(x, 2)",
                "tsql": "POWER(x, 2)",
            },
        )

        self.validate_all(
            "MAP[ARRAY[a, c],ARRAY[b, d]]",
            read={
                "clickhouse": "map(a, b, c, d)",
                "duckdb": "MAP([a, c], [b, d])",
                "hive": "MAP(a, b, c, d)",
                "presto": "MAP(ARRAY[a, c], ARRAY[b, d])",
                "spark": "MAP(a, b, c, d)",
            },
        )

        self.validate_all(
            "SELECT MAP['test','-18000']",
            read={
                "trino": "SELECT map(split('test',','), split('-18000',','))",
            },
        )

        self.validate_all(
            "SELECT MAP[ARRAY['test'],ARRAY['-18000']]",
            read={
                "databricks": "SELECT map(split('test',','), split('-18000',','))",
            },
        )

        self.validate_all(
            "SELECT TO_TIMESTAMP('2024-11-09', 'dd-MM-YY')",
            read={"trino": "SELECT date_parse('2024-11-09', '%d-%m-%y')"},
        )

        self.validate_all(
            "SELECT LATERAL VIEW EXPLODE(a)", read={"databricks": "SELECT LATERAL VIEW EXPLODE(a)"}
        )

        self.validate_all(
            "SELECT LATERAL VIEW EXPLODE(a) t2 AS date_column",
            read={"databricks": "SELECT LATERAL VIEW EXPLODE(a) t2 AS date_column"},
        )

        self.validate_identity("SELECT a FROM tab WHERE a != 5")
        self.validate_all(
            "SELECT a FROM tab WHERE a <> 5",
            read={
                "databricks": "SELECT a FROM tab WHERE a <> 5",
                "snowflake": "SELECT a FROM tab WHERE a <> 5",
            },
        )
        self.validate_all(
            "SELECT a FROM tab WHERE a != 5",
            read={
                "databricks": "SELECT a FROM tab WHERE a != 5",
                "snowflake": "SELECT a FROM tab WHERE a != 5",
            },
        )

        self.validate_all("SELECT DAYS('2024-11-09')", read={"trino": "SELECT DAYS('2024-11-09')"})

        self.validate_all(
            "SELECT LAST_DAY(CAST('2024-11-09' AS TIMESTAMP))",
            read={"trino": "SELECT LAST_DAY_OF_MONTH(CAST('2024-11-09' AS TIMESTAMP))"},
        )

        self.validate_identity("SELECT LAST_DAY(CAST('2024-11-09' AS TIMESTAMP), UNIT)")

        self.validate_identity("SELECT A IS NOT NULL")

        self.validate_all(
            "SELECT A IS NOT NULL",
            read={
                "trino": "SELECT A IS NOT NULL",
                "snowflake": "SELECT A IS NOT NULL",
                "databricks": "SELECT A IS NOT NULL",
            },
        )

        self.validate_all(
            "CAST(A AS VARCHAR)",
            read={
                "snowflake": "AS_VARCHAR(A)",
            },
        )

        # Snippet taken from an Airmeet query
        self.validate_all(
            "CAST(JSON_EXTRACT(f.value, '$.value') AS VARCHAR)",
            read={"snowflake": "as_varchar(f.value : value)"},
        )

        self.validate_all(
            "COALESCE(CAST(discount_percentage AS VARCHAR), '0%')",
            read={
                "snowflake": "COALESCE(AS_VARCHAR(discount_percentage), '0%')",
            },
        )

        self.validate_all(
            "SELECT DAYOFWEEKISO('2024-11-09')",
            read={
                "trino": "SELECT day_of_week('2024-11-09')",
            },
        )

        self.validate_all(
            "SELECT EXTRACT(DOY FROM CAST('2024-08-09' AS TIMESTAMP))",
            read={
                "databricks": "SELECT dayofyear('2024-08-09')",
            },
        )

        self.validate_all(
            "SELECT EXTRACT(DOY FROM CAST('2024-08-09' AS TIMESTAMP))",
            read={
                "databricks": "SELECT DAY_OF_YEAR('2024-08-09')",
            },
        )

        self.validate_all(
            "SELECT CURRENT_DATE",
            read={
                "databricks": "select curdate()",
            },
        )

        self.validate_all(
            "SELECT CURRENT_TIMESTAMP",
            read={
                "databricks": "SELECT CURRENT_TIMESTAMP()",
                "snowflake": "select current_timestamp()",
            },
        )

        self.validate_all(
            "POSITION(needle in haystack from c)",
            write={
                "spark": "LOCATE(needle, haystack, c)",
                "clickhouse": "POSITION(haystack, needle, c)",
                "snowflake": "CHARINDEX(needle, haystack, c)",
                "mysql": "LOCATE(needle, haystack, c)",
            },
        )

        # check it onece
        # self.validate_all(
        #     "SELECT FORMAT_DATE('2024-11-09 09:08:07', 'dd-MM-YY')",
        #     read={"trino": "SELECT format_datetime('2024-11-09 09:08:07', '%d-%m-%y')"},
        # )
        self.validate_all(
            "SELECT FORMAT_DATETIME(CAST('2025-07-21 15:30:00' AS TIMESTAMP), '%Y-%m-%d')",
            read={
                "trino": "SELECT FORMAT_DATETIME(TIMESTAMP '2025-07-21 15:30:00', '%Y-%m-%d')",
                "athena": "SELECT FORMAT_DATETIME(TIMESTAMP '2025-07-21 15:30:00', '%Y-%m-%d')",
            },
        )

        self.validate_all(
            "SELECT ARRAY_POSITION(1.9, ARRAY[1, 2, 3, 1.9])",
            read={
                "trino": "SELECT ARRAY_position(ARRAY[1, 2, 3, 1.9],1.9)",
                "snowflake": "SELECT ARRAY_position(1.9, ARRAY[1, 2, 3, 1.9])",
                "databricks": "SELECT ARRAY_position(ARRAY[1, 2, 3, 1.9],1.9)",
                "postgres": "SELECT ARRAY_position(ARRAY[1, 2, 3, 1.9],1.9)",
                "starrocks": "SELECT ARRAY_position(ARRAY[1, 2, 3, 1.9],1.9)",
            },
            write={
                "trino": "SELECT ARRAY_POSITION(ARRAY[1, 2, 3, 1.9], 1.9)",
                "snowflake": "SELECT ARRAY_POSITION(1.9, [1, 2, 3, 1.9])",
                "databricks": "SELECT ARRAY_POSITION(ARRAY(1, 2, 3, 1.9), 1.9)",
                "postgres": "SELECT ARRAY_POSITION(ARRAY[1, 2, 3, 1.9], 1.9)",
                "starrocks": "SELECT ARRAY_POSITION([1, 2, 3, 1.9], 1.9)",
            },
        )

        self.validate_all(
            "SELECT SIZE(ARRAY[1, 2, 3])",
            read={
                "trino": "SELECT CARDINALITY(ARRAY[1, 2, 3])",
                "snowflake": "SELECT ARRAY_SIZE(ARRAY_CONSTRUCT(1, 2, 3))",
                "databricks": "SELECT ARRAY_SIZE(ARRAY[1, 2, 3])",
            },
            write={
                "trino": "SELECT CARDINALITY(ARRAY[1, 2, 3])",
                "snowflake": "SELECT ARRAY_SIZE([1, 2, 3])",
            },
        )

        self.validate_all(
            "SELECT SIZE(TRANSFORM(ARRAY[1, 2, 3], x -> x * 2))",
            read={
                "databricks": "SELECT ARRAY_SIZE(transform(array(1, 2, 3), x -> x * 2))",
                "athena": "SELECT ARRAY_SIZE(transform(array(1, 2, 3), x -> x * 2))",
                "snowflake": "SELECT ARRAY_SIZE(transform(array(1, 2, 3), x -> x * 2))",
            },
        )

        self.validate_all(
            "ARRAY_CONTAINS(x, 1)",
            read={
                "duckdb": "LIST_HAS(x, 1)",
                "snowflake": "ARRAY_CONTAINS(1, x)",
                "trino": "CONTAINS(x, 1)",
                "presto": "CONTAINS(x, 1)",
                "hive": "ARRAY_CONTAINS(x, 1)",
                "spark": "ARRAY_CONTAINS(x, 1)",
            },
            write={
                "duckdb": "ARRAY_CONTAINS(x, 1)",
                "presto": "CONTAINS(x, 1)",
                "hive": "ARRAY_CONTAINS(x, 1)",
                "spark": "ARRAY_CONTAINS(x, 1)",
                "snowflake": "ARRAY_CONTAINS(1, x)",
            },
        )

        self.validate_all(
            "SELECT ARRAY_CONTAINS(ARRAY[100, 200, 300], 200)",
            read={
                "databricks": "SELECT array_contains(array(100, 200, 300), 200)",
                "snowflake": "SELECT array_contains(200, array_construct(100, 200, 300))",
            },
        )

        # This functions tests the `_parse_filter_array` functions that we have written.
        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[5, -6, NULL, 7], x -> x > 0)",
            read={"trino": "SELECT filter(ARRAY[5, -6, NULL, 7], x -> x > 0)"},
        )

        self.validate_all(
            "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
            read={
                "trino": "SELECT approx_distinct(a) FROM foo",
                "duckdb": "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
                "presto": "SELECT APPROX_DISTINCT(a) FROM foo",
                "hive": "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
                "spark": "SELECT APPROX_COUNT_DISTINCT(a) FROM foo",
            },
        )

        self.validate_all(
            "SELECT APPROX_COUNT_DISTINCT(col1) FILTER(WHERE col2 = 10) FROM (VALUES (1, 10), (1, 10), (2, 10), (2, 10), (3, 10), (1, 12)) AS tab(col1, col2)",
            read={
                "databricks": "SELECT APPROX_COUNT_DISTINCT(col1) FILTER(WHERE col2 = 10) FROM (VALUES (1, 10), (1, 10), (2, 10), (2, 10), (3, 10), (1, 12)) AS tab(col1, col2)",
            },
        )

        self.validate_all(
            "SELECT LATERAL FLATTEN(input => mv.content) AS f",
            read={"snowflake": "select lateral flatten(input => mv.content) f"},
        )

        self.validate_all(
            "SELECT LOCATE('ehe', 'hahahahehehe')",
            read={"trino": "SELECT STRPOS('hahahahehehe','ehe')"},
        )

        # we are not writing test for databricks below here because implementation of function is such that it is based on from_dialect
        # and in the test below we do not send from dialect as arg which would result in wrong or failed test.
        self.validate_all(
            "SELECT JSON_EXTRACT(x, '$.name')",
            read={
                "trino": "SELECT JSON_QUERY(x, '$.name')",
                "presto": "SELECT JSON_EXTRACT(x, '$.name')",
                "hive": "SELECT GET_JSON_OBJECT(x, '$.name')",
                "spark": "SELECT GET_JSON_OBJECT(x, '$.name')",
            },
        )

        self.validate_all(
            "SELECT CURRENT_TIMESTAMP",
            read={
                "databricks": "select GETDATE()",
            },
        )

        self.validate_all(
            "SELECT DATE_DIFF('DAY', CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))",
            read={
                "trino": "SELECT date_diff('DAY', CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))",
                "snowflake": "SELECT DATEDIFF(DAY, CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))",
                "presto": "SELECT date_diff('DAY', CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))",
            },
            write={
                "e6": "SELECT DATE_DIFF('DAY', CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))"
            },
        )

        self.validate_all(
            "SELECT DATE_DIFF('DAY', CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))",
            read={
                "databricks": "SELECT DATEDIFF(SQL_TSI_DAY, CAST('2024-11-11' AS DATE), CAST('2024-11-09' AS DATE))",
            },
        )

        self.validate_all(
            "SELECT TIMESTAMP_ADD('HOUR', 1, CAST('2003-01-02 11:59:59' AS TIMESTAMP))",
            read={
                "databricks": "SELECT TIMESTAMPADD(SQL_TSI_HOUR, 1, TIMESTAMP'2003-01-02 11:59:59')",
            },
        )

        self.validate_all(
            "SELECT WIDTH_BUCKET(5.3, 0.2, 10.6, 5)",
            read={
                "databricks": "SELECT width_bucket(5.3, 0.2, 10.6, 5)",
                "snowflake": "SELECT width_bucket(5.3, 0.2, 10.6, 5)",
                "trino": "SELECT width_bucket(5.3, 0.2, 10.6, 5)",
                "athena": "SELECT width_bucket(5.3, 0.2, 10.6, 5)",
            },
        )

        self.validate_all(
            "SELECT FROM_UNIXTIME(1674797653)",
            read={
                "trino": "SELECT from_unixtime(1674797653)",
            },
        )

        self.validate_all(
            "SELECT FROM_UNIXTIME(unixtime / 1000)",
            read={"trino": "SELECT from_unixtime(unixtime/1000)"},
        )

        self.validate_all(
            "SELECT FROM_UTC_TIMESTAMP(CAST('2016-08-31' AS TIMESTAMP), 'Asia/Seoul')",
            read={
                "databricks": "SELECT FROM_UTC_TIMESTAMP('2016-08-31', 'Asia/Seoul')",
            },
        )

        self.validate_all("SELECT AVG(x)", read={"trino": "SELECT AVG(x)"})

        self.validate_all(
            "SELECT MAX_BY(a.id, a.timestamp) FROM a",
            read={
                "bigquery": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "clickhouse": "SELECT argMax(a.id, a.timestamp) FROM a",
                "duckdb": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "snowflake": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "spark": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "databricks": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "teradata": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
            },
            write={
                "e6": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "bigquery": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "clickhouse": "SELECT argMax(a.id, a.timestamp) FROM a",
                "duckdb": "SELECT ARG_MAX(a.id, a.timestamp) FROM a",
                "presto": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "snowflake": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "spark": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "databricks": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
                "teradata": "SELECT MAX_BY(a.id, a.timestamp) FROM a",
            },
        )

        self.validate_all(
            "ARBITRARY(x)",
            read={
                "bigquery": "ANY_VALUE(x)",
                "clickhouse": "any(x)",
                "databricks": "ANY_VALUE(x)",
                "doris": "ANY_VALUE(x)",
                "drill": "ANY_VALUE(x)",
                "duckdb": "ANY_VALUE(x)",
                "mysql": "ANY_VALUE(x)",
                "oracle": "ANY_VALUE(x)",
                "redshift": "ANY_VALUE(x)",
                "snowflake": "ANY_VALUE(x)",
                "spark": "ANY_VALUE(x)",
            },
        )

        self.validate_all(
            "STARTS_WITH('abc', 'a')",
            read={
                "spark": "STARTSWITH('abc', 'a')",
                "presto": "STARTS_WITH('abc', 'a')",
                "snowflake": "STARTSWITH('abc', 'a')",
            },
        )

        self.validate_all(
            "SELECT CONTAINS_SUBSTR('X', 'Y')",
            read={"snowflake": "SELECT CONTAINS('X','Y')"},
            write={"snowflake": "SELECT CONTAINS('X', 'Y')"},
        )

        self.validate_all(
            "SELECT ELEMENT_AT(X, 4)",
            read={
                "snowflake": "SELECT get(X, 3)",
                "trino": "SELECT ELEMENT_AT(X, 4)",
                "databricks": "SELECT ELEMENT_AT(X, 4)",
                "spark": "SELECT ELEMENT_AT(X, 4)",
                "duckdb": "SELECT X[4]",
            },
            write={
                "snowflake": "SELECT X[3]",
                "trino": "SELECT ELEMENT_AT(X, 4)",
                "databricks": "SELECT TRY_ELEMENT_AT(X, 4)",
                "spark": "SELECT TRY_ELEMENT_AT(X, 4)",
                "duckdb": "SELECT X[4]",
            },
        )

        self.validate_all(
            "ELEMENT_AT(X, 5)",
            read={
                "databricks": "GET(X, 4)",
            },
        )

        self.validate_all(
            "SELECT CASE WHEN SIZE(arr) > 3 THEN TRY_ELEMENT_AT(TRANSFORM(arr, x -> x * 2), -2) ELSE TRY_ELEMENT_AT(arr, 1) END AS resul FROM (VALUES (ARRAY[1, 2, 3, 4]), (ARRAY[10, 20])) AS tab(arr)",
            read={
                "databricks": "SELECT CASE WHEN size(arr) > 3 THEN try_element_at(transform(arr, x -> x * 2), -2) ELSE try_element_at(arr, 1) END AS resul FROM VALUES (array(1, 2, 3, 4)), (array(10, 20)) AS tab(arr)",
            },
        )

        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[1, 2, 3, 4], x -> TRY_ELEMENT_AT(ARRAY[TRUE, FALSE, TRUE], x) = TRUE) AS filtered",
            read={
                "databricks": "SELECT filter(array(1, 2, 3, 4), x -> try_element_at(array(true, false, true), x) = true) AS filtered",
            },
        )

        self.validate_all(
            "SELECT TRY_ELEMENT_AT(f.CustomTargeting, 'kpeid')",
            read={
                "databricks": "SELECT TRY_ELEMENT_AT(f.CustomTargeting, 'kpeid')",
            },
        )

        # Old test case - dot notation no longer supported for bracket access
        # self.validate_all(
        #     'SELECT X."B"',
        #     read={
        #         "snowflake": "SELECT X['B']",
        #         "trino": "SELECT X['B']",
        #         "databricks": "SELECT X['B']",
        #         "spark": "SELECT X['B']",
        #         "duckdb": "SELECT X['B']",
        #     },
        # )

        # New test case - bracket access now uses ELEMENT_AT for map access
        self.validate_all(
            "SELECT ELEMENT_AT(X, 'B')",
            read={
                "snowflake": "SELECT X['B']",
                "trino": "SELECT X['B']",
                "databricks": "SELECT X['B']",
                "spark": "SELECT X['B']",
                "duckdb": "SELECT X['B']",
            },
        )

        # map[...] bracket syntax inside VALUES should be preserved as-is.
        # Databricks uses MAP() with parens for map construction, so map[...]
        # in INSERT VALUES is not an ELEMENT_AT operation.
        self.validate_all(
            "INSERT INTO t1 (selection) VALUES (map['report_id', '221be455', 'name', 'ED SHEERAN'])",
            read={
                "databricks": "INSERT INTO t1 (selection) VALUES (map['report_id', '221be455', 'name', 'ED SHEERAN'])",
            },
        )

        self.validate_all(
            "INSERT INTO t1 (selection, report_id) VALUES (map['k1', 'v1', 'k2', 'v2'], '123')",
            read={
                "databricks": "INSERT INTO t1 (selection, report_id) VALUES (map['k1', 'v1', 'k2', 'v2'], '123')",
            },
        )

        # map(...) with parens inside INSERT VALUES should preserve as map(...)
        # and NOT be rewritten to MAP[ARRAY[...], ARRAY[...]]
        self.assertEqual(
            parse_one(
                "INSERT INTO t1 (selection) VALUES (map('k1', 'v1', 'k2', 'v2'))",
                read="databricks",
            ).sql("e6"),
            "INSERT INTO t1 (selection) VALUES (map('k1', 'v1', 'k2', 'v2'))",
        )

        self.assertEqual(
            parse_one(
                "INSERT INTO t1 (selection, name) VALUES (map('product_id', '46208865', 'name', 'PEOPLE WATCHING'), 'test')",
                read="databricks",
            ).sql("e6"),
            "INSERT INTO t1 (selection, name) VALUES (map('product_id', '46208865', 'name', 'PEOPLE WATCHING'), 'test')",
        )

        # map(...) with 2 args inside INSERT VALUES should also preserve
        self.validate_all(
            "INSERT INTO t1 (selection) VALUES (map('k1', 'v1'))",
            read={
                "databricks": "INSERT INTO t1 (selection) VALUES (map('k1', 'v1'))",
            },
        )

        # map(...) in UPDATE SET should preserve as map(...)
        self.assertEqual(
            parse_one(
                "UPDATE t1 SET col1 = map('k1', 'v1', 'k2', 'v2') WHERE id = 1",
                read="databricks",
            ).sql("e6"),
            "UPDATE t1 SET col1 = map('k1', 'v1', 'k2', 'v2') WHERE id = 1",
        )

        # map(...) in INSERT SELECT should convert to MAP[ARRAY[...], ARRAY[...]]
        self.validate_all(
            "INSERT INTO t1 SELECT MAP[ARRAY['k1'],ARRAY['v1']] FROM t2",
            read={
                "databricks": "INSERT INTO t1 SELECT map('k1', 'v1') FROM t2",
            },
        )

        # map(...) in regular SELECT should convert to MAP[ARRAY[...], ARRAY[...]]
        self.validate_all(
            "SELECT MAP[ARRAY['k1'],ARRAY['v1']] FROM t1",
            read={
                "databricks": "SELECT map('k1', 'v1') FROM t1",
            },
        )

        # map['key'] in SELECT (not inside VALUES) should still convert to ELEMENT_AT
        self.validate_all(
            "SELECT ELEMENT_AT(map, 'key') FROM t1",
            read={
                "databricks": "SELECT map['key'] FROM t1",
            },
        )

        self.validate_all(
            "SELECT CONVERT_TIMEZONE('Asia/Seoul', 'UTC', CAST('2016-08-31' AS TIMESTAMP))",
            read={"databricks": "SELECT to_utc_timestamp('2016-08-31', 'Asia/Seoul')"},
        )

        self.validate_all(
            "TO_JSON(x)",
            read={
                "spark": "TO_JSON(x)",
                "bigquery": "TO_JSON_STRING(x)",
                "presto": "JSON_FORMAT(x)",
            },
            write={
                "bigquery": "TO_JSON_STRING(x)",
                "duckdb": "CAST(TO_JSON(x) AS TEXT)",
                "presto": "JSON_FORMAT(CAST(x AS JSON))",
                "spark": "TO_JSON(x)",
            },
        )

        self.validate_all(
            "SELECT JSON_EXTRACT(c1, '$.item[1].price')",
            read={"databricks": "SELECT GET_JSON_OBJECT(c1, '$.item[1].price')"},
        )
        self.validate_all(
            "SELECT JSON_EXTRACT(c1, '$.box[1].price')",
            read={"databricks": "SELECT c1:box[1].price"},
        )

        self.validate_all(
            "SELECT meta:bincounttaskmeta FROM silver_mongo.tms.tasks",
            read={"databricks": "SELECT meta:bincounttaskmeta FROM silver_mongo.tms.tasks "},
        )

        self.validate_all(
            'SELECT meta:"bincounttaskmeta" FROM silver_mongo.tms.tasks',
            read={"databricks": "SELECT meta:`bincounttaskmeta` FROM silver_mongo.tms.tasks "},
        )

        self.validate_all(
            'SELECT associate:"Leg 2 Status" AS leg_2_status FROM silver_pii.kapture.rider_chat_ticket',
            read={
                "databricks": "select associate :`Leg 2 Status` as leg_2_status from silver_pii.kapture.rider_chat_ticket;"
            },
        )

        self.validate_all(
            'SELECT CAST(STAFF:is_active AS BOOLEAN) AS "staff_is_active" FROM silver_mongo.tms.staffs LIMIT 100',
            read={
                "databricks": "SELECT STAFF:is_active::boolean AS `staff_is_active` FROM silver_mongo.tms.staffs LIMIT 100"
            },
        )

        self.validate_all(
            "TO_JSON(X)",
            read={
                "presto": "JSON_FORMAT(CAST(X as JSON))",
            },
        )
        self.validate_all(
            "SELECT FORMAT('%s%%', 123)",
            read={
                "presto": "SELECT FORMAT('%s%%', 123)",
                "trino": "SELECT FORMAT('%s%%', 123)",
            },
        )

        self.validate_all(
            "SELECT EXTRACT(FIELDSTR FROM date_expr)",
            read={
                "databricks": "SELECT DATE_PART(FIELDSTR, date_expr)",
                "e6": "SELECT EXTRACT(FIELDSTR FROM date_expr)",
            },
        )

        self.validate_all(
            "SELECT A IS NOT NULL",
            read={"databricks": "SELECT ISNOTNULL(A)"},
            write={"databricks": "SELECT NOT A IS NULL"},
        )

        self.validate_all(
            "SELECT EXTRACT(QUARTER FROM CAST('2016-08-31' AS DATE))",
            read={"databricks": "SELECT QUARTER('2016-08-31')"},
        )

        self.validate_all(
            "SELECT MIN(DATE) AS C1 FROM (SELECT DATE FROM cdr_adhoc_analysis.default.gr_3p_demand_ix_revenue WHERE (((mappedflag = 'mapped' AND parent_advertiser_name_clean = 'toronto-dominion bank (td bank group)') AND seller_defined = 'yes') AND COALESCE(YEAR(TO_DATE(DATE)), 0) = 2025) AND COALESCE(EXTRACT(QUARTER FROM CAST(DATE AS DATE)), 0) = 3) AS ITBL",
            read={
                "databricks": "SELECT MIN(DATE) AS C1 FROM (SELECT DATE FROM cdr_adhoc_analysis.default.gr_3p_demand_ix_revenue WHERE (((mappedflag = 'mapped' AND parent_advertiser_name_clean = 'toronto-dominion bank (td bank group)') AND seller_defined = 'yes') AND COALESCE(YEAR(DATE), 0) = 2025) AND COALESCE(QUARTER(DATE), 0) = 3) AS ITBL"
            },
        )

        self.validate_all(
            "SELECT A IS NULL",
            read={"databricks": "SELECT ISNULL(A)"},
            write={"databricks": "SELECT A IS NULL"},
        )

        self.validate_all(
            "TO_CHAR(CAST(x AS TIMESTAMP),'y')",
            read={
                "snowflake": "TO_VARCHAR(x, y)",
                "databricks": "TO_CHAR(x, y)",
                "oracle": "TO_CHAR(x, y)",
                "teradata": "TO_CHAR(x, y)",
            },
            write={
                "databricks": "TO_CHAR(CAST(x AS TIMESTAMP), y)",
                "drill": "TO_CHAR(CAST(x AS TIMESTAMP), y)",
                "oracle": "TO_CHAR(CAST(x AS TIMESTAMP), y)",
                "postgres": "TO_CHAR(CAST(x AS TIMESTAMP), y)",
                "snowflake": "TO_CHAR(CAST(x AS TIMESTAMP), y)",
                "teradata": "TO_CHAR(CAST(x AS TIMESTAMP), y)",
            },
        )

        self.validate_all(
            "SELECT TIMESTAMP_DIFF('YEAR', CAST('2021-01-01' AS DATE), CAST('1900-03-28' AS DATE))",
            read={
                "databricks": "SELECT timestampdiff(SQL_TSI_YEAR, DATE'2021-01-01', DATE'1900-03-28')"
            },
        )

        self.validate_all(
            "SPLIT_PART(attr.RPT_SHORT_DESC, ' ', 1) = CAST(LEFT(dc.div_no, 3) AS BIGINT)",
            read={
                "databricks": "SPLIT_PART(attr.RPT_SHORT_DESC, ' ', 1) = BIGINT(LEFT(dc.div_no, 3))"
            },
        )

        self.validate_all(
            "SELECT CAST('2023-12-25T10:30:00Z' AS timestamp_tz)",
            read={"databricks": "SELECT FROM_ISO8601_TIMESTAMP('2023-12-25T10:30:00Z')"},
        )

        self.validate_all(
            "SELECT CAST(col AS JSON)",
            read={"databricks": "select cast(col as JSON)"},
        )
        for unit in ["SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "YEAR"]:
            self.validate_all(
                f"SELECT TIMESTAMP_DIFF('{unit}', date1, date2)",
                read={
                    "databricks": f"SELECT TIMEDIFF('{unit}', date1, date2)",
                    "e6": f"SELECT TIMESTAMP_DIFF('{unit}', date1, date2)",
                },
                write={
                    "e6": f"SELECT TIMESTAMP_DIFF('{unit}', date1, date2)",
                },
            )

            self.validate_all(
                "SELECT TIMESTAMP_DIFF('HOUR', start1, end1), TIMESTAMP_DIFF('MINUTE', start2, end2)",
                read={
                    "databricks": "SELECT TIMEDIFF('HOUR', start1, end1), TIMEDIFF('MINUTE', start2, end2)",
                },
                write={
                    "e6": "SELECT TIMESTAMP_DIFF('HOUR', start1, end1), TIMESTAMP_DIFF('MINUTE', start2, end2)",
                },
            )

            self.validate_all(
                "SELECT ABS(TIMESTAMP_DIFF('MINUTE', start_time, end_time))",
                read={
                    "databricks": "SELECT ABS(TIMEDIFF('MINUTE', start_time, end_time))",
                },
                write={
                    "e6": "SELECT ABS(TIMESTAMP_DIFF('MINUTE', start_time, end_time))",
                },
            )
            self.validate_all(
                "SELECT AVG(TIMESTAMP_DIFF('HOUR', start_time, end_time)) FROM sessions",
                read={
                    "databricks": "SELECT AVG(TIMEDIFF('HOUR', start_time, end_time)) FROM sessions",
                },
                write={
                    "e6": "SELECT AVG(TIMESTAMP_DIFF('HOUR', start_time, end_time)) FROM sessions",
                },
            )

        # A multidialect region read as Postgres keeps the Databricks TIMESTAMPDIFF(unit, start, end)
        self.validate_all(
            "SELECT TIMESTAMP_DIFF('MONTH', start_time, end_time)",
            read={
                "databricks": "SELECT TIMESTAMPDIFF(MONTH, start_time, end_time)",
                "postgres": "SELECT TIMESTAMPDIFF(MONTH, start_time, end_time)",
            },
        )

        self.validate_all(
            "SELECT CORR(c1, c2) FROM (VALUES (3, 2), (3, 3), (3, 3), (6, 4)) AS tab(c1, c2)",
            read={
                "databricks": "SELECT corr(c1, c2) FROM VALUES (3, 2), (3, 3), (3, 3), (6, 4) as tab(c1, c2)"
            },
        )

        self.validate_all(
            "SELECT COVAR_POP(c1, c2) FROM (VALUES (1, 1), (2, 2), (2, 2), (3, 3)) AS tab(c1, c2)",
            read={
                "databricks": "SELECT covar_pop(c1, c2) FROM VALUES (1, 1), (2, 2), (2, 2), (3, 3) AS tab(c1, c2)"
            },
        )

        self.validate_all(
            "SELECT URL_DECODE('http%3A%2F%2Fspark.apache.org%2Fpath%3Fquery%3D1')",
            read={
                "databricks": "SELECT URL_DECODE('http%3A%2F%2Fspark.apache.org%2Fpath%3Fquery%3D1')",
                "athena": "SELECT URL_DECODE('http%3A%2F%2Fspark.apache.org%2Fpath%3Fquery%3D1')",
                "trino": "SELECT URL_DECODE('http%3A%2F%2Fspark.apache.org%2Fpath%3Fquery%3D1')",
            },
        )

        # FIND_IN_SET function tests - Databricks to E6 transpilation
        self.validate_all(
            "SELECT ARRAY_POSITION('ab', SPLIT('abc,b,ab,c,def', ','))",
            read={
                "databricks": "SELECT FIND_IN_SET('ab', 'abc,b,ab,c,def')",
            },
        )

        self.validate_all(
            "SELECT ARRAY_POSITION('test', SPLIT('hello,world,test', ','))",
            read={
                "databricks": "SELECT FIND_IN_SET('test', 'hello,world,test')",
            },
        )

        # Test FIND_IN_SET with column references
        self.validate_all(
            "SELECT ARRAY_POSITION(search_col, SPLIT(list_col, ',')) FROM table1",
            read={
                "databricks": "SELECT FIND_IN_SET(search_col, list_col) FROM table1",
            },
        )

        self.validate_all(
            'SELECT cc_rec_end_date "date" FROM tpcds_1000.call_center ORDER BY 1 ASC NULLS FIRST',
            read={
                "databricks": "select cc_rec_end_date as date from tpcds_1000.call_center order by 1 asc"
            },
        )

        self.validate_all(
            'SELECT cc_rec_end_date "date" FROM tpcds_1000.call_center ORDER BY 1 DESC NULLS LAST',
            read={
                "databricks": "select cc_rec_end_date as date from tpcds_1000.call_center order by 1 desc"
            },
        )

        self.validate_all(
            "SELECT trans_start, CONCAT(LPAD(HOUR(trans_start), 2, '0'), ':', LPAD(MINUTE(trans_start), 2, '0'), ':', LPAD(SECOND(trans_start), 2, '0')) AS formatted_time FROM t",
            read={"snowflake": "select trans_start, TIME(trans_start)AS formatted_time FROM t"},
        )

        self.validate_all(
            "SELECT * FROM abc PIVOT(SUM(abc) AS DUS, 'dummy' AS dummy FOR breakdown_subtype_fullname IN ('Compact Disc', 'Digital Track'))",
            read={
                "databricks": "select * from abc PIVOT(SUM(abc) AS DUS, 'dummy' as dummy FOR breakdown_subtype_fullname IN ( 'Compact Disc', 'Digital Track')) "
            },
        )

        self.validate_all(
            "SELECT a.FirstName, a.LastName, \"EXISTS\"(ARRAY[1, 2, 3], x -> MOD(x, 2) = 0) FROM Person.Person AS a WHERE EXISTS (SELECT * FROM HumanResources.Employee AS b WHERE a.BusinessEntityID = b.BusinessEntityID AND a.LastName = 'Johnson')",
            read={
                "databricks": "SELECT a.FirstName, a.LastName, exists(array(1, 2, 3), x -> x % 2 == 0) FROM Person.Person AS a WHERE EXISTS (SELECT * FROM HumanResources.Employee AS b WHERE a.BusinessEntityID = b.BusinessEntityID AND a.LastName = 'Johnson')"
            },
        )

        self.validate_all(
            'WITH cte AS (SELECT ARRAY_AGG(1) AS "values") SELECT MAP_FROM_ENTRIES(ARRAY_AGG(STRUCT(2, "values"))) FROM cte',
            read={
                "databricks": "with cte as (select array_agg(1) as values) SELECT map_from_entries(array_agg(struct(2, values))) from cte"
            },
        )

        self.validate_all(
            "SELECT CAST(UNBASE64('U3BhcmsgU1FM') AS VARCHAR)",
            read={"databricks": "SELECT cast(unbase64('U3BhcmsgU1FM') AS STRING)"},
        )

        self.validate_all(
            'SELECT "perf_exp_qa_6zmhw2quv9uoavwzgpvjezzm".getdek()',
            read={"databricks": "select `perf_exp_qa_6zmhw2quv9uoavwzgpvjezzm`.getdek()"},
        )

        self.validate_all(
            "SELECT CAST(col1 AS VARBINARY) FROM tab1",
            read={"databricks": "SELECT cast(col1 AS BINARY) FROM tab1"},
        )

    def test_exists_simplification_with_env_flag(self):
        """Test EXISTS simplification when SIMPLIFY_EXISTS_WITHOUT_FROM env flag is set"""

        # Test simple EXISTS without FROM clause
        os.environ["SIMPLIFY_EXISTS_WITHOUT_FROM"] = "true"
        try:
            # Simple case - EXISTS without FROM should be simplified
            self.validate_all(
                "SELECT abc.* FROM main.experiments_db.array_test AS abc WHERE abc.id = 103",
                read={
                    "databricks": "SELECT abc.* FROM main.experiments_db.array_test abc WHERE EXISTS (SELECT 1 WHERE abc.id = 103)"
                },
            )

            # Complex case with multiple EXISTS clauses - EXISTS with FROM kept, EXISTS without FROM simplified
            self.validate_all(
                "SELECT * FROM \"entity_v\" AS ev1_0 LEFT JOIN EntityAttributeValue_v AS a1_0 ON ev1_0.entityID = a1_0.entityID JOIN OrgHierarchy AS oh1_0 ON oh1_0.orgID = ev1_0.orgID AND (oh1_0.isDeleted = FALSE) WHERE (ev1_0.UTCOffsetMinutes = 0) AND (EXISTS (SELECT \"1x\" FROM Issues_V_IssueManagementCurrentStageApprovers AS sa1_0 WHERE sa1_0.currentStageApproverId IN ('7a74d569-ec47-4634-a6c3-2efbb0c37c3d') AND ev1_0.entityID = sa1_0.issueId AND (sa1_0.UTCOffsetMinutes = 0)) OR EXISTS (SELECT 1 FROM EntityAttributeValue_v AS a2_0 WHERE a2_0.attributeName = 'Owners' AND a2_0.attributeValueID = '7a74d569-ec47-4634-a6c3-2efbb0c37c3d' AND ev1_0.entityID = a2_0.entityID) OR EXISTS (SELECT 1 FROM EntityAttributeValue_v AS a3_0 WHERE a3_0.attributeName = 'Approvers' AND a3_0.attributeValueID = '7a74d569-ec47-4634-a6c3-2efbb0c37c3d' AND ev1_0.entityID = a3_0.entityID) OR ev1_0.createdByUserEmail IN ('renato.chavez@zendesk.com') OR oh1_0.parentOrgID = '1c8870c0-5cdd-4838-9709-a7a5430471ab')",
                read={
                    "databricks": "SELECT * FROM `entity_v` ev1_0 LEFT JOIN EntityAttributeValue_v a1_0 ON ev1_0.entityID = a1_0.entityID JOIN OrgHierarchy oh1_0 ON oh1_0.orgID = ev1_0.orgID AND (oh1_0.isDeleted = false) WHERE (ev1_0.UTCOffsetMinutes = 0) AND (EXISTS(SELECT 1x FROM Issues_V_IssueManagementCurrentStageApprovers sa1_0 WHERE sa1_0.currentStageApproverId IN ('7a74d569-ec47-4634-a6c3-2efbb0c37c3d') AND ev1_0.entityID = sa1_0.issueId AND (sa1_0.UTCOffsetMinutes = 0)) OR EXISTS(SELECT 1 FROM EntityAttributeValue_v a2_0 WHERE a2_0.attributeName = 'Owners' AND a2_0.attributeValueID = '7a74d569-ec47-4634-a6c3-2efbb0c37c3d' AND ev1_0.entityID = a2_0.entityID) OR EXISTS(SELECT 1 FROM EntityAttributeValue_v a3_0 WHERE a3_0.attributeName = 'Approvers' AND a3_0.attributeValueID = '7a74d569-ec47-4634-a6c3-2efbb0c37c3d' AND ev1_0.entityID = a3_0.entityID) OR EXISTS(SELECT 1 WHERE ev1_0.createdByUserEmail IN ('renato.chavez@zendesk.com')) OR oh1_0.parentOrgID = '1c8870c0-5cdd-4838-9709-a7a5430471ab')"
                },
            )
        finally:
            # Clean up environment variable
            if "SIMPLIFY_EXISTS_WITHOUT_FROM" in os.environ:
                del os.environ["SIMPLIFY_EXISTS_WITHOUT_FROM"]

        # Test that without the flag, EXISTS remains unchanged
        self.validate_all(
            "SELECT abc.* FROM main.experiments_db.array_test AS abc WHERE EXISTS (SELECT 1 WHERE abc.id = 103)",
            read={
                "databricks": "SELECT abc.* FROM main.experiments_db.array_test abc WHERE EXISTS (SELECT 1 WHERE abc.id = 103)"
            },
        )

    def test_regex(self):
        self.validate_all(
            "REGEXP_REPLACE('abcd', 'ab', '')",
            read={
                "presto": "REGEXP_REPLACE('abcd', 'ab', '')",
                "spark": "REGEXP_REPLACE('abcd', 'ab', '')",
                "databricks": "REGEXP_REPLACE('abcd', 'ab', '')",
                "postgres": "REGEXP_REPLACE('abcd', 'ab', '')",
                "duckdb": "REGEXP_REPLACE('abcd', 'ab', '')",
                "snowflake": "REGEXP_REPLACE('abcd', 'ab', '')",
            },
            write={
                "presto": "REGEXP_REPLACE('abcd', 'ab', '')",
                "spark": "REGEXP_REPLACE('abcd', 'ab', '')",
                "postgres": "REGEXP_REPLACE('abcd', 'ab', '')",
                "duckdb": "REGEXP_REPLACE('abcd', 'ab', '')",
                "snowflake": "REGEXP_REPLACE('abcd', 'ab', '')",
                "databricks": "REGEXP_REPLACE('abcd', 'ab', '')",
            },
        )

        self.validate_all(
            "SELECT REGEXP_REPLACE('100-200', pattern, 'num', 4)",
            read={
                "databricks": "SELECT REGEXP_REPLACE('100-200', pattern, 'num', 4)",
            },
        )

        self.validate_all(
            "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
            read={
                "databricks": "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
                "snowflake": "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
                "trino": "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
            },
            write={
                "databricks": "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
                "snowflake": "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
                "trino": "SELECT REGEXP_COUNT('Steven Jones and Stephen Smith are the best players', 'Ste(v|ph)en')",
            },
        )

        self.validate_all(
            "SELECT REGEXP_COUNT(a, '[[:punct:]][[:alnum:]]+[[:punct:]]', 1, 'i')",
            read={
                "databricks": "SELECT REGEXP_COUNT(a, '[[:punct:]][[:alnum:]]+[[:punct:]]', 1, 'i')",
            },
        )

        self.validate_all(
            "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]', 0)",
            read={
                "bigquery": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "trino": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "presto": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "snowflake": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "duckdb": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "spark": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]', 0)",
                "databricks": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]', 0)",
            },
            write={
                "bigquery": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "trino": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "presto": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "snowflake": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]', 0)",
                "duckdb": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]', 0)",
                "spark": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
                "databricks": "REGEXP_EXTRACT_ALL('a1_a2a3_a4A5a6', 'a[0-9]')",
            },
        )

        self.validate_all(
            "REGEXP_EXTRACT('abc', '(a)(b)(c)', 1)",
            read={
                "hive": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "spark2": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "spark": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "databricks": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
            },
            write={
                "hive": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "spark2": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "spark": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "databricks": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "presto": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "trino": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
                "duckdb": "REGEXP_EXTRACT('abc', '(a)(b)(c)')",
            },
        )

        self.validate_all(
            "REGEXP_LIKE(a, 'x')",
            read={
                "duckdb": "REGEXP_MATCHES(a, 'x')",
                "presto": "REGEXP_LIKE(a, 'x')",
                "hive": "a RLIKE 'x'",
                "spark": "a RLIKE 'x'",
                "databricks": "a RLIKE 'x'",
                "bigquery": "REGEXP_CONTAINS(a, 'x')",
                "postgres": "RLIKE(a, 'x')",
            },
            write={
                "spark": "a RLIKE 'x'",
                "databricks": "a RLIKE 'x'",
                "duckdb": "REGEXP_MATCHES(a, 'x')",
                "presto": "REGEXP_LIKE(a, 'x')",
                "bigquery": "REGEXP_CONTAINS(a, 'x')",
            },
        )

        self.validate_all(
            "SELECT FROM gold_us_prod.content.gld_cross_brand_live WHERE affiliate_links_count >= 5 AND REGEXP_LIKE(full_url, 'gift') AND REGEXP_REPLACE(s.page, '^(.*?)$', '$1') = CONCAT('https://', full_url)",
            read={
                "databricks": "SELECT FROM gold_us_prod.content.gld_cross_brand_live WHERE affiliate_links_count >= 5 AND full_url RLIKE 'gift' AND regexp_replace(s.page, '^(.*?)$', '$1') = CONCAT('https://', full_url)",
            },
        )

        self.validate_all(
            "SPLIT(x, 'a.')",
            read={
                "duckdb": "STR_SPLIT(x, 'a.')",
                "presto": "SPLIT(x, 'a.')",
                "hive": "SPLIT(x, 'a.')",
                "spark": "SPLIT(x, 'a.')",
            },
        )
        self.validate_all(
            "SPLIT(x, 'a.')",
            read={
                "duckdb": "STR_SPLIT_REGEX(x, 'a.')",
                "presto": "REGEXP_SPLIT(x, 'a.')",
            },
        )
        self.validate_all(
            "SIZE(x)",
            read={
                "duckdb": "ARRAY_LENGTH(x)",
                "presto": "CARDINALITY(x)",
                "trino": "CARDINALITY(x)",
                "hive": "SIZE(x)",
                "spark": "SIZE(x)",
            },
        )

        self.validate_all(
            "LOCATE('A', 'ABC')",
            read={
                "trino": "STRPOS('ABC', 'A')",
                "snowflake": "POSITION('A', 'ABC')",
                "presto": "STRPOS('ABC', 'A')",
            },
        )

    def test_parse_filter_array(self):
        self.validate_all(
            "FILTER_ARRAY(the_array, x -> x > 0)",
            write={
                "presto": "FILTER(the_array, x -> x > 0)",
                "hive": "FILTER(the_array, x -> x > 0)",
                "spark": "FILTER(the_array, x -> x > 0)",
                "snowflake": "FILTER(the_array, x -> x > 0)",
            },
        )

        # Test FILTER_ARRAY with positive numbers
        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[1, 2, 3, 4, 5], x -> x > 3)",
            read={
                "trino": "SELECT filter(ARRAY[1, 2, 3, 4, 5], x -> x > 3)",
                "snowflake": "SELECT filter(ARRAY_CONSTRUCT(1, 2, 3, 4, 5), x -> x > 3)",
                "databricks": "SELECT filter(ARRAY[1, 2, 3, 4, 5], x -> x > 3)",
            },
        )

        # Test FILTER_ARRAY with negative numbers
        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[-5, -4, -3, -2, -1], x -> x <= -3)",
            read={
                "trino": "SELECT filter(ARRAY[-5, -4, -3, -2, -1], x -> x <= -3)",
                "snowflake": "SELECT filter(ARRAY_CONSTRUCT(-5, -4, -3, -2, -1), x -> x <= -3)",
                "databricks": "SELECT filter(ARRAY[-5, -4, -3, -2, -1], x -> x <= -3)",
            },
        )

        # Test FILTER_ARRAY with NULL values
        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[NULL, 1, NULL, 2], x -> x IS NOT NULL)",
            read={
                "trino": "SELECT filter(ARRAY[NULL, 1, NULL, 2], x -> x IS NOT NULL)",
                "snowflake": "SELECT filter(ARRAY_CONSTRUCT(NULL, 1, NULL, 2), x -> x IS NOT NULL)",
                "databricks": "SELECT filter(ARRAY[NULL, 1, NULL, 2], x -> x IS NOT NULL)",
            },
        )

        # Test FILTER_ARRAY with complex condition
        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[1, 2, 3, 4, 5], x -> MOD(x, 2) = 0)",
            read={
                "trino": "SELECT filter(ARRAY[1, 2, 3, 4, 5], x -> x % 2 = 0)",
                "snowflake": "SELECT filter(ARRAY_CONSTRUCT(1, 2, 3, 4, 5), x -> x % 2 = 0)",
                "databricks": "SELECT filter(ARRAY[1, 2, 3, 4, 5], x -> x % 2 = 0)",
            },
        )

        # Test FILTER_ARRAY with nested arrays
        self.validate_all(
            "SELECT FILTER_ARRAY(ARRAY[ARRAY[1, 2], ARRAY[3, 4]], x -> SIZE(x) = 2)",
            read={
                "trino": "SELECT filter(ARRAY[ARRAY[1, 2], ARRAY[3, 4]], x -> cardinality(x) = 2)",
                "snowflake": "SELECT filter(ARRAY_CONSTRUCT(ARRAY_CONSTRUCT(1, 2), ARRAY_CONSTRUCT(3, 4)), x -> ARRAY_SIZE(x) = 2)",
            },
        )

        self.validate_all(
            "SELECT FILTER_ARRAY(the_array, (e, i) -> MOD(i, 2) = 0 AND e > 0)",
            read={
                "databricks": "select filter(the_array, (e, i) -> i % 2 = 0 AND e > 0)",
                "snowflake": "select filter(the_array, (e, i) -> i % 2 = 0 AND e > 0)",
                "trino": "select filter(the_array, (e, i) -> i % 2 = 0 AND e > 0)",
            },
            write={
                "databricks": "SELECT FILTER(the_array, (e, i) -> i % 2 = 0 AND e > 0)",
                "snowflake": "SELECT FILTER(the_array, (e, i) -> i % 2 = 0 AND e > 0)",
                "trino": "SELECT FILTER(the_array, (e, i) -> i % 2 = 0 AND e > 0)",
            },
        )

    def test_group_concat(self):
        self.validate_all(
            "SELECT c_birth_country AS country, LISTAGG(c_first_name, '')",
            read={"snowflake": "SELECT c_birth_country as country, listagg(c_first_name)"},
        )

        self.validate_all(
            "SELECT c_birth_country AS country, LISTAGG(DISTINCT c_first_name, '')",  # We are expecting
            read={"snowflake": "SELECT c_birth_country as country, listagg(distinct c_first_name)"},
        )

        self.validate_all(
            "SELECT c_birth_country AS country, LISTAGG(DISTINCT c_first_name, ', ')",  # We are expecting
            read={
                "snowflake": "SELECT c_birth_country as country, listagg(distinct c_first_name, ', ')"
            },
        )

        self.validate_all(
            "SELECT c_birth_country AS country, LISTAGG(c_first_name, ' | ')",  # We are expecting
            read={"snowflake": "SELECT c_birth_country as country, listagg(c_first_name, ' | ')"},
        )

    def test_named_struct(self):
        self.validate_identity("SELECT NAMED_STRUCT('key_1', 'one', 'key_2', NULL)")

        self.validate_all(
            "NAMED_STRUCT('key_1', 'one', 'key_2', NULL)",
            read={
                "bigquery": "JSON_OBJECT(['key_1', 'key_2'], ['one', NULL])",
                "duckdb": "JSON_OBJECT('key_1', 'one', 'key_2', NULL)",
                "snowflake": "OBJECT_CONSTRUCT_KEEP_NULL('key_1', 'one', 'key_2', NULL)",
            },
            write={
                "bigquery": "JSON_OBJECT('key_1', 'one', 'key_2', NULL)",
                "duckdb": "JSON_OBJECT('key_1', 'one', 'key_2', NULL)",
                "snowflake": "OBJECT_CONSTRUCT_KEEP_NULL('key_1', 'one', 'key_2', NULL)",
            },
        )

        self.validate_all(
            "SELECT a.*, TO_JSON(ARRAY[STRUCT(x_start AS x, y_start AS y), STRUCT(x_end AS x, y_start AS y), STRUCT(x_end AS x, y_end AS y), STRUCT(x_start AS x, y_end AS y)]) AS geometry",
            read={
                "databricks": "select a.*, to_json(array(struct (x_start as x, y_start as y),struct (x_end as x, y_start as y),struct (x_end as x, y_end as y),struct (x_start as x, y_end as y))) as geometry",
            },
        )

    def test_struct(self):
        # STRUCT goes to the planner as STRUCT, never rewritten to NAMED_STRUCT
        self.validate_identity("SELECT STRUCT(1, 2)")
        self.validate_identity("SELECT STRUCT(a AS x, b) FROM t")

        self.validate_all(
            "STRUCT('one' AS key_1, NULL AS key_2)",
            read={"databricks": "struct ('one' as key_1, NULL as key_2)"},
        )
        self.validate_all(
            "SELECT STRUCT(1, 2)",
            read={"databricks": "SELECT struct(1, 2)"},
        )
        self.validate_all(
            "SELECT STRUCT(a AS x, b) FROM t",
            read={"databricks": "SELECT struct(a AS x, b) FROM t"},
        )
        self.validate_all(
            "SELECT STRUCT(1, 2)",
            read={
                "snowflake": "SELECT STRUCT(1, 2)",
                "bigquery": "SELECT STRUCT(1, 2)",
            },
        )

    def test_json_extract(self):
        self.validate_identity(
            """SELECT JSON_EXTRACT('{"fruits": [{"apples": 5, "oranges": 10}, {"apples": 2, "oranges": 4}], "vegetables": [{"lettuce": 7, "kale": 8}]}', '$.fruits.apples') AS string_array"""
        )

        self.validate_all(
            """SELECT JSON_EXTRACT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$farm.barn.color')""",
            write={
                "bigquery": """SELECT JSON_EXTRACT_SCALAR('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$.farm.barn.color')""",
                "databricks": """SELECT '{ "farm": {"barn": { "color": "red", "feed stocked": true }}}':farm.barn.color""",
                "duckdb": """SELECT '{ "farm": {"barn": { "color": "red", "feed stocked": true }}}' ->> '$.farm.barn.color'""",
                "postgres": """SELECT JSON_EXTRACT_PATH_TEXT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', 'farm', 'barn', 'color')""",
                "presto": """SELECT JSON_EXTRACT_SCALAR('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$.farm.barn.color')""",
                "redshift": """SELECT JSON_EXTRACT_PATH_TEXT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', 'farm', 'barn', 'color')""",
                "spark": """SELECT GET_JSON_OBJECT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$.farm.barn.color')""",
                "sqlite": """SELECT '{ "farm": {"barn": { "color": "red", "feed stocked": true }}}' ->> '$.farm.barn.color'""",
            },
        )
        #
        self.validate_all(
            """SELECT JSON_VALUE('{"fruits": [{"apples": 5, "oranges": 10}, {"apples": 2, "oranges": 4}], "vegetables": [{"lettuce": 7, "kale": 8}]}', '$.fruits.apples') AS string_array""",
            write={
                "e6": """SELECT JSON_EXTRACT('{"fruits": [{"apples": 5, "oranges": 10}, {"apples": 2, "oranges": 4}], "vegetables": [{"lettuce": 7, "kale": 8}]}', '$.fruits.apples') AS string_array"""
            },
        )

        self.validate_all(
            """SELECT JSON_VALUE('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', 'farm')""",
            write={
                "bigquery": """SELECT JSON_EXTRACT_SCALAR('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$.farm')""",
                "databricks": """SELECT '{ "farm": {"barn": { "color": "red", "feed stocked": true }}}':farm""",
                "duckdb": """SELECT '{ "farm": {"barn": { "color": "red", "feed stocked": true }}}' ->> '$.farm'""",
                "postgres": """SELECT JSON_EXTRACT_PATH_TEXT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', 'farm')""",
                "presto": """SELECT JSON_EXTRACT_SCALAR('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$.farm')""",
                "redshift": """SELECT JSON_EXTRACT_PATH_TEXT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', 'farm')""",
                "spark": """SELECT GET_JSON_OBJECT('{ "farm": {"barn": { "color": "red", "feed stocked": true }}}', '$.farm')""",
                "sqlite": """SELECT '{ "farm": {"barn": { "color": "red", "feed stocked": true }}}' ->> '$.farm'""",
            },
        )

        self.validate_all(
            "SELECT JSON_EXTRACT(attributesJSON, ?)",
            read={"databricks": "SELECT GET_JSON_OBJECT(attributesJSON, ?)"},
        )

        self.validate_all(
            "SELECT FROM_JSON(JSON_EXTRACT(ra1_0.attributesJSON, ?), ?)",
            read={"databricks": "SELECT FROM_JSON(GET_JSON_OBJECT(ra1_0.attributesJSON, ?), ?)"},
        )

        # Bracket notation: get_json_object with $['key'] path (map/array access)
        self.validate_all(
            r"""SELECT JSON_EXTRACT(ra1_0.attributesWithLinkTypeJSON, '$[\'DestinationAccessLinkType:assets:dataRetention\']')""",
            read={
                "databricks": r"""SELECT GET_JSON_OBJECT(ra1_0.attributesWithLinkTypeJSON, '$[\'DestinationAccessLinkType:assets:dataRetention\']')""",
            },
        )

        # Dot notation: get_json_object with $.field path (struct access)
        self.validate_all(
            "SELECT JSON_EXTRACT(endpoints, '$.youtube')",
            read={
                "databricks": "SELECT GET_JSON_OBJECT(endpoints, '$.youtube')",
            },
        )

        # Dot notation: nested path
        self.validate_all(
            "SELECT JSON_EXTRACT(col, '$.foo.bar')",
            read={
                "databricks": "SELECT GET_JSON_OBJECT(col, '$.foo.bar')",
            },
        )

        # from_json: backtick 'value' keyword in struct type definition
        self.validate_all(
            "SELECT FROM_JSON(col, 'struct<`value`: string, valueKey: string>')",
            read={
                "databricks": "SELECT from_json(col, 'struct<value: string, valueKey: string>')",
            },
        )

    def test_from_json_schema_newlines(self):
        # A view's FROM_JSON schema is frequently written multi-line for readability. The e6
        # engine re-parses that 2nd arg as a TYPE (a JsonSchema() sub-parser over the string
        # body) whose lexer skips whitespace but has no rule for a backslash -- so emitting the
        # real newlines as "\n" (backslash-n) fails with "Lexical error ... Encountered \".
        # Whitespace is insignificant in a type descriptor, so it is flattened to keep the emitted
        # descriptor backslash-free (and still parse to the same type).
        self.validate_all(
            "SELECT EXPLODE(FROM_JSON(qa, 'array<struct< id:string, answer:string >>')) FROM t",
            read={
                "databricks": (
                    "SELECT EXPLODE(FROM_JSON(qa, 'array<struct<\n"
                    "  id:string,\n"
                    "  answer:string\n"
                    ">>')) FROM t"
                ),
            },
        )
        # An already single-line schema is left untouched (the flatten is idempotent).
        self.validate_all(
            "SELECT FROM_JSON(x, 'array<struct<id:string, answer:string>>') FROM t",
            read={
                "databricks": "SELECT FROM_JSON(x, 'array<struct<id:string, answer:string>>') FROM t",
            },
        )

    def test_variant_bracket_json_path(self):
        # A leading array index on a PARSE_JSON/variant root is variant navigation, not
        # array ELEMENT_AT (which the planner rejects for the {metadata, value} variant
        # struct). E6 renders it as colon syntax: PARSE_JSON(c)[0]:id -> PARSE_JSON(c):[0]:id.
        self.validate_all(
            "SELECT PARSE_JSON(c):[0]:id::VARCHAR AS x FROM t",
            read={
                "snowflake": "SELECT PARSE_JSON(c)[0]:id::TEXT AS x FROM t",
            },
        )

        # Already-colon input is preserved (not rewritten).
        self.validate_all(
            "SELECT PARSE_JSON(c):[0]:id::VARCHAR AS x FROM t",
            read={
                "snowflake": "SELECT PARSE_JSON(c):[0]:id::TEXT AS x FROM t",
            },
        )

        # Standalone bracket on a variant root (no trailing colon path).
        self.validate_all(
            "SELECT PARSE_JSON(c):[0] AS x FROM t",
            read={
                "snowflake": "SELECT PARSE_JSON(c)[0] AS x FROM t",
            },
        )

        # Colon-only navigation (no bracket).
        self.validate_all(
            "SELECT PARSE_JSON(c):id::VARCHAR AS x FROM t",
            read={
                "snowflake": "SELECT PARSE_JSON(c):id::TEXT AS x FROM t",
            },
        )

        # A ::ARRAY cast in front of a variant index folds the index into the colon
        # path AND drops the redundant array cast (E6 has no CAST(... AS ARRAY)).
        self.validate_all(
            "SELECT PARSE_JSON(c):[0]:id::VARCHAR AS x FROM t",
            read={
                "snowflake": "SELECT PARSE_JSON(c)::ARRAY[0]:id::TEXT AS x FROM t",
            },
        )

        # Real ServiceTitan dbt model (jpm_submittal): two variant-bracket columns.
        self.validate_all(
            'SELECT T.ID, PARSE_JSON(T.FIELDS_SYS_STATUS_CATEGORY_VALUE):[0]:id::VARCHAR AS STATUS_CATEGORY_ID, PARSE_JSON(T.FIELDS_SYS_PRIORITY_VALUE):[0]:id::VARCHAR AS PRIORITY FROM "e6datapoc_catalogForTS"."e6datapoc.icebergForTS"."jpm_submittal" AS T LIMIT 100',
            read={
                "snowflake": 'SELECT T.ID, PARSE_JSON(T.FIELDS_SYS_STATUS_CATEGORY_VALUE)[0]:id::TEXT AS STATUS_CATEGORY_ID, PARSE_JSON(T.FIELDS_SYS_PRIORITY_VALUE)[0]:id::TEXT AS PRIORITY FROM "e6datapoc_catalogForTS"."e6datapoc.icebergForTS"."jpm_submittal" T LIMIT 100',
            },
        )

        # Real ServiceTitan dbt model (jpm_requests_rfi): plain [0] columns plus two
        # ::ARRAY[0] columns where the redundant array cast must also be dropped.
        self.validate_all(
            'SELECT T.ID, PARSE_JSON(T.FIELDS_SYS_STATUS_CATEGORY_VALUE):[0]:id::VARCHAR AS STATUS_CATEGORY_ID, PARSE_JSON(T.FIELDS_SYS_PRIORITY_VALUE):[0]:id::VARCHAR AS PRIORITY, PARSE_JSON(T.FIELDS_JPM_REQUESTS_COST_IMPACT_VALUE):[0]:id::VARCHAR AS COST_IMPACT_ID, PARSE_JSON(T.FIELDS_JPM_REQUESTS_SCHEDULE_IMPACT_VALUE):[0]:id::VARCHAR AS SCHEDULE_IMPACT_ID FROM "e6datapoc_catalogForTS"."e6datapoc.icebergForTS"."jpm_requests_rfi" AS T LIMIT 100',
            read={
                "snowflake": 'SELECT T.ID, PARSE_JSON(T.FIELDS_SYS_STATUS_CATEGORY_VALUE)[0]:id::TEXT AS STATUS_CATEGORY_ID, PARSE_JSON(T.FIELDS_SYS_PRIORITY_VALUE)[0]:id::TEXT AS PRIORITY, PARSE_JSON(T.FIELDS_JPM_REQUESTS_COST_IMPACT_VALUE)::ARRAY[0]:id::TEXT AS COST_IMPACT_ID, PARSE_JSON(T.FIELDS_JPM_REQUESTS_SCHEDULE_IMPACT_VALUE)::ARRAY[0]:id::TEXT AS SCHEDULE_IMPACT_ID FROM "e6datapoc_catalogForTS"."e6datapoc.icebergForTS"."jpm_requests_rfi" T LIMIT 100',
            },
        )

    def test_try_parse_json(self):
        """Snowflake TRY_PARSE_JSON is parsed as ParseJSON(safe=True); the TRY_ prefix
        must be preserved on output, not collapsed to PARSE_JSON."""
        import sqlglot

        # Reported query: TRY_PARSE_JSON with variant navigation.
        result = sqlglot.transpile(
            "SELECT try_parse_json(value):CalculationOption FROM namedvalue",
            read="snowflake",
            write="e6",
        )[0]
        self.assertEqual(
            result,
            "SELECT JSON_EXTRACT(TRY_PARSE_JSON(value), '$.CalculationOption') FROM namedvalue",
        )

        # Bare TRY_PARSE_JSON (no variant navigation) is preserved.
        result = sqlglot.transpile(
            "SELECT try_parse_json(value) FROM namedvalue",
            read="snowflake",
            write="e6",
        )[0]
        self.assertEqual(result, "SELECT TRY_PARSE_JSON(value) FROM namedvalue")

        # Non-safe PARSE_JSON is unaffected.
        result = sqlglot.transpile(
            "SELECT parse_json(value):CalculationOption FROM namedvalue",
            read="snowflake",
            write="e6",
        )[0]
        self.assertEqual(
            result,
            "SELECT JSON_EXTRACT(PARSE_JSON(value), '$.CalculationOption') FROM namedvalue",
        )

    def test_array_slice(self):
        self.validate_all(
            "SELECT ARRAY_SLICE(A, B, C + B)",
            read={
                "databricks": "SELECT SLICE(A,B,C)",
                "presto": "SELECT SLICE(A,B,C)",
            },
        )
        self.validate_all(
            "SELECT ARRAY_SLICE(A,B,C)",
            write={
                "databricks": "SELECT SLICE(A, B, C - B)",
                "presto": "SELECT SLICE(A, B, C - B)",
                "snowflake": "SELECT ARRAY_SLICE(A, B, C)",
            },
        )

        self.validate_all(
            "SELECT ARRAY_SLICE(ARRAY['a', 'b', 'c', 'd', 'e'], -3, 5 + -3) AS result",
            read={"databricks": "SELECT slice(array('a', 'b', 'c', 'd', 'e'), -3, 5) AS result"},
        )

        self.validate_all(
            "SELECT ARRAY_SLICE(TRANSFORM(SEQUENCE(1, 6), x -> x * 2), 2, 3 + 2)",
            read={
                "databricks": "SELECT slice(transform(sequence(1, 6), x -> x * 2), 2, 3)",
            },
        )

    def test_trim(self):
        self.validate_all(
            "TRIM('a' FROM 'abc')",
            read={
                "bigquery": "TRIM('abc', 'a')",
                "snowflake": "TRIM('abc', 'a')",
                "databricks": "TRIM('a' FROM 'abc')",
            },
            write={
                "bigquery": "TRIM('abc', 'a')",
                "snowflake": "TRIM('abc', 'a')",
                "databricks": "TRIM('a' FROM 'abc')",
            },
        )

        self.validate_all(
            "LTRIM('H', 'Hello World')",
            read={
                "oracle": "LTRIM('Hello World', 'H')",
                "clickhouse": "TRIM(LEADING 'H' FROM 'Hello World')",
                "databricks": "TRIM(LEADING 'H' FROM 'Hello World')",
                "snowflake": "LTRIM('Hello World', 'H')",
                "bigquery": "LTRIM('Hello World', 'H')",
            },
            write={
                "clickhouse": "TRIM(LEADING 'H' FROM 'Hello World')",
                "oracle": "LTRIM('Hello World', 'H')",
                "snowflake": "LTRIM('Hello World', 'H')",
                "bigquery": "LTRIM('Hello World', 'H')",
                "databricks": "LTRIM('H', 'Hello World')",
            },
        )

        self.validate_all(
            "RTRIM('d', 'Hello World')",
            read={
                "clickhouse": "TRIM(TRAILING 'd' FROM 'Hello World')",
                "databricks": "TRIM(TRAILING 'd' FROM 'Hello World')",
                "oracle": "RTRIM('Hello World', 'd')",
                "snowflake": "RTRIM('Hello World', 'd')",
                "bigquery": "RTRIM('Hello World', 'd')",
            },
            write={
                "clickhouse": "TRIM(TRAILING 'd' FROM 'Hello World')",
                "databricks": "RTRIM('d', 'Hello World')",
                "oracle": "RTRIM('Hello World', 'd')",
                "snowflake": "RTRIM('Hello World', 'd')",
                "bigquery": "RTRIM('Hello World', 'd')",
            },
        )

        self.validate_all(
            "TRIM('abcSpark')",
            read={
                "databricks": "TRIM(BOTH from 'abcSpark')",
                "snowflake": "TRIM('abcSpark')",
                "oracle": "TRIM(BOTH from 'abcSpark')",
                "bigquery": "TRIM('abcSpark')",
                "clickhouse": "TRIM(BOTH from 'abcSpark')",
            },
            write={
                "databricks": "TRIM('abcSpark')",
                "snowflake": "TRIM('abcSpark')",
                "oracle": "TRIM('abcSpark')",
                "bigquery": "TRIM('abcSpark')",
                "clickhouse": "TRIM('abcSpark')",
            },
        )

        self.validate_all(
            "TRIM(BOTH trimstr FROM 'abcSpark')",
            read={
                "databricks": "TRIM(BOTH trimstr FROM 'abcSpark')",
                "oracle": "TRIM(BOTH trimstr FROM 'abcSpark')",
                "clickhouse": "TRIM(BOTH trimstr FROM 'abcSpark')",
            },
            write={
                "databricks": "TRIM(BOTH trimstr FROM 'abcSpark')",
                "oracle": "TRIM(BOTH trimstr FROM 'abcSpark')",
                "clickhouse": "TRIM(BOTH trimstr FROM 'abcSpark')",
            },
        )

        self.validate_all(
            "SELECT EXTRACT(DAY FROM CAST('2025-04-08' AS DATE))",
            read={
                "snowflake": "SELECT DATE_PART(day, '2025-04-08'::DATE)",
                "databricks": "SELECT date_part('day', DATE'2025-04-08')",
            },
        )

    def test_aggregate(self):
        self.validate_all(
            "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY col) FROM (VALUES (1), (2), (2), (3), (4), (NULL)) AS tab(col)",
            read={
                "databricks": "SELECT median(col) FROM VALUES (1), (2), (2), (3), (4), (NULL) AS tab(col)"
            },
        )

        self.validate_all(
            "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY CASE WHEN cc.cost_type = 'relative' THEN (cd.'value' * rt.'value') ELSE cd.'value' END)",
            read={
                "databricks": "MEDIAN(CASE WHEN cc.cost_type = 'relative' THEN (cd.'value' * rt.'value') ELSE cd.'value' END)"
            },
        )

        self.validate_all(
            "SELECT MEDIAN(DISTINCT col) FROM (VALUES (1), (2), (2), (3), (4), (NULL)) AS tab(col)",
            read={
                "databricks": "SELECT median(DISTINCT col) FROM VALUES (1), (2), (2), (3), (4), (NULL) AS tab(col)"
            },
        )

        self.validate_all(
            """ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cd."value" * CASE WHEN cc.cost_type = 'relative' THEN 100 ELSE 1 END), 6)""",
            read={
                "databricks": "ROUND(MEDIAN(cd.`value` * CASE WHEN cc.cost_type = 'relative' THEN 100 ELSE 1 END), 6)"
            },
        )

        self.validate_all(
            """ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY cd."value" * CASE WHEN COUNT(DISTINCT (col)) > 10 THEN 100 ELSE 1 END), 6)""",
            read={
                "databricks": "ROUND(MEDIAN(cd.`value` * CASE WHEN count(distinct(col)) > 10 THEN 100 ELSE 1 END), 6)"
            },
        )

        self.validate_all(
            "SELECT AVG(DISTINCT col) FROM (VALUES (1), (1), (2)) AS tab(col)",
            read={"databricks": "SELECT avg(DISTINCT col) FROM VALUES (1), (1), (2) AS tab(col);"},
        )

        self.validate_all(
            "SELECT MIN(colA) FROM table1",
            read={"databricks": "select min(colA) from table1"},
            write={"databricks": "SELECT MIN(colA) FROM table1"},
        )

        self.validate_all(
            "SELECT COUNT(DISTINCT colA, colB) FROM table1",
            read={"databricks": "SELECT count(distinct colA, colB) FROM table1"},
            write={"databricks": "SELECT COUNT(DISTINCT colA, colB) FROM table1"},
        )

        self.validate_all(
            "SELECT MAX(col) FROM table1", read={"databricks": "SELECT max(col) FROM table1"}
        )

        self.validate_all(
            "SELECT DISTINCT (colA) FROM table1",
            read={"databricks": "select distinct(colA) from table1"},
        )

        self.validate_all(
            "SELECT SUM(colA) FROM table1", read={"databricks": "select sum(colA) from table1;"}
        )

        self.validate_all(
            "SELECT ARBITRARY(colA) FROM table1",
            read={"databricks": "select arbitrary(colA) from table1;"},
        )

        self.validate_all(
            "SELECT ARBITRARY(col) IGNORE NULLS FROM (VALUES (NULL), (5), (20)) AS tab(col)",
            read={
                "databricks": "SELECT any_value(col) IGNORE NULLS FROM VALUES (NULL), (5), (20) AS tab(col)"
            },
        )

        self.validate_all(
            "SELECT department, LISTAGG(employee_name, ', ') FROM employees GROUP BY department",
            read={
                "postgres": "SELECT department, STRING_AGG(employee_name, ', ') FROM employees GROUP BY department"
            },
        )

        self.validate_all(
            "SELECT deal, channel_id, organic_rank, overall_rank, sponsored_rank, banner_position FROM sam.serp_data GROUP BY 1, 1.1, 2, 2.2",
            read={
                "databricks": "select deal, channel_id, organic_rank, overall_rank, sponsored_rank, banner_position from sam.serp_data group by 0.1, 1, 1.1, 2, 2.2"
            },
        )

    def test_math(self):
        self.validate_all("SELECT CEIL(5.4)", read={"databricks": "SELECT ceil(5.4)"})

        self.validate_all("SELECT CEIL(3345.1, -2)", read={"databricks": "SELECT ceil(3345.1, -2)"})
        self.validate_all("SELECT FLOOR(5.4)", read={"databricks": "SELECT floor(5.4)"})

        self.validate_all(
            "SELECT FLOOR(3345.1, -2)", read={"databricks": "SELECT floor(3345.1, -2)"}
        )

        self.validate_all(
            """SELECT transaction_id, amount, transaction_date, CEIL(MONTH(TO_DATE(transaction_date)) / 3.0) AS qtr, CEIL(amount / 1000) * 1000 AS amount_rounded_up, CASE WHEN CEIL(amount / 1000) * 1000 > 10000 THEN 'Large' WHEN CEIL(amount / 1000) * 1000 > 5000 THEN 'Medium' ELSE 'Small' END AS transaction_size FROM financial_transactions WHERE YEAR(TO_DATE(transaction_date)) = 2023""",
            read={
                "databricks": "SELECT transaction_id, amount, transaction_date, CEIL(MONTH(transaction_date)/3.0) AS "
                "qtr, CEIL(amount/1000) * 1000 AS amount_rounded_up, CASE WHEN CEIL(amount/1000) * "
                "1000 > 10000 THEN 'Large' WHEN CEIL(amount/1000) * 1000 > 5000 THEN 'Medium' ELSE "
                "'Small' END AS transaction_size FROM financial_transactions WHERE YEAR("
                "transaction_date) = 2023"
            },
        )

        self.validate_all("SELECT ROUND(5.678)", read={"databricks": "select round(5.678)"})

        self.validate_all("SELECT ROUND(5.678, 2)", read={"databricks": "select round(5.678, 2)"})

        self.validate_all(
            "SELECT account_id, transaction_type, ROUND(SUM(amount), 2) AS total_amount, ROUND(AVG(amount), "
            "2) AS avg_amount, ROUND(SUM(amount) * CASE WHEN currency = 'EUR' THEN 1.08 WHEN currency = 'GBP' THEN "
            "1.23 ELSE 1.0 END, 2) AS usd_equivalent, ROUND(SUM(amount) / NULLIF(COUNT(DISTINCT MONTH(TO_DATE("
            "transaction_date))), 0), 2) AS monthly_avg FROM transactions WHERE YEAR(TO_DATE(transaction_date)) = "
            "2023 GROUP BY account_id, transaction_type, currency HAVING ROUND(SUM(amount), 2) > 1000",
            read={
                "databricks": "SELECT account_id, transaction_type, ROUND(SUM(amount), 2) AS total_amount, ROUND(AVG("
                "amount), 2) AS avg_amount, ROUND(SUM(amount) * CASE WHEN currency = 'EUR' THEN 1.08 "
                "WHEN currency = 'GBP' THEN 1.23 ELSE 1.0 END, 2) AS usd_equivalent, ROUND(SUM(amount) "
                "/ NULLIF(COUNT(DISTINCT MONTH(transaction_date)), 0), 2) AS monthly_avg FROM "
                "transactions WHERE YEAR(transaction_date) = 2023 GROUP BY account_id, "
                "transaction_type, currency HAVING ROUND(SUM(amount), 2) > 1000"
            },
        )

        self.validate_all(
            "CASE WHEN prev_mrr IS NOT NULL THEN ABS(mrr - prev_mrr) ELSE mrr END AS mrr_diff",
            read={
                "databricks": "CASE WHEN prev_mrr is not null then abs(mrr - prev_mrr) ELSE mrr END as mrr_diff"
            },
        )

        self.validate_all(
            "SELECT customer_id, COUNT(*) AS invoices, ROUND(AVG(ABS(DATE_DIFF('DAY', payment_date, due_date))), "
            "1) AS avg_days_deviation, ROUND(STDDEV(ABS(DATE_DIFF('DAY', payment_date, due_date))), "
            "1) AS stddev_days_deviation, SUM(CASE WHEN payment_date > due_date THEN 1 ELSE 0 END) AS late_payments, "
            "SUM(CASE WHEN payment_date < due_date THEN 1 ELSE 0 END) AS early_payments, ROUND(100.0 * SUM(CASE WHEN "
            "payment_date > due_date THEN 1 ELSE 0 END) / COUNT(*), 1) AS late_payment_rate FROM invoices WHERE "
            "payment_date IS NOT NULL AND YEAR(TO_DATE(TO_DATE(due_date))) = 2023 GROUP BY customer_id HAVING COUNT("
            "*) > 5 ORDER BY avg_days_deviation DESC NULLS LAST",
            read={
                "databricks": """SELECT customer_id, COUNT(*) AS invoices, ROUND(AVG(ABS(DATE_DIFF('DAY', 
                payment_date, due_date))), 1) AS avg_days_deviation, ROUND(STDDEV(ABS(DATE_DIFF('DAY', payment_date, 
                due_date))), 1) AS stddev_days_deviation, SUM(CASE WHEN payment_date > due_date THEN 1 ELSE 0 END) AS 
                late_payments, SUM(CASE WHEN payment_date < due_date THEN 1 ELSE 0 END) AS early_payments, 
                ROUND(100.0 * SUM(CASE WHEN payment_date > due_date THEN 1 ELSE 0 END) / COUNT(*), 
                1) AS late_payment_rate FROM invoices WHERE payment_date IS NOT NULL AND YEAR(TO_DATE(due_date)) = 
                2023 GROUP BY customer_id HAVING COUNT(*) > 5 ORDER BY avg_days_deviation DESC"""
            },
        )

        self.validate_all(
            "CASE WHEN SIGN(actual_value - predicted_value) = SIGN(actual_value - LAG(predicted_value) OVER ("
            "PARTITION BY model_id ORDER BY forecast_date)) THEN 1 ELSE 0 END",
            read={
                "databricks": """ CASE WHEN SIGN(actual_value - predicted_value) = SIGN(actual_value - 
                LAG(predicted_value) OVER (PARTITION BY model_id ORDER BY forecast_date)) THEN 1 ELSE 0 END """
            },
        )

        # self.validate_all(
        #     "SELECT SIGN(INTERVAL -1 DAY)", read={"databricks": "SELECT sign(INTERVAL'-1' DAY)"}
        # )

        self.validate_all(
            "SELECT CURRENT_TIMESTAMP + INTERVAL '1 WEEK' + INTERVAL '2 HOUR'",
            read={
                "databricks": "SELECT CURRENT_TIMESTAMP + INTERVAL '1 week 2 hours'",
            },
        )

        self.validate_all(
            "INTERVAL '5 MINUTE' + INTERVAL '30 SECOND' + INTERVAL '500 MILLISECOND'",
            read={"databricks": "INTERVAL '5 minutes 30 seconds 500 milliseconds'"},
        )

        self.validate_all("SELECT MOD(2, 1.8)", read={"databricks": "SELECT mod(2, 1.8)"})

        self.validate_all("SELECT MOD(2, 1.8)", read={"databricks": "SELECT 2 % 1.8"})

        self.validate_all(
            "ROUND(SQRT(AVG(POWER(actual_value - predicted_value, 2))), 2)",
            read={"databricks": "ROUND(SQRT(AVG(POWER(actual_value - predicted_value, 2))), 2)"},
        )

        self.validate_all("SELECT POWER(2, 3)", read={"databricks": "SELECT pow(2, 3)"})

        self.validate_all(
            "SELECT c1, FACTORIAL(c1) FROM RANGE(-1, 22) AS t(c1)",
            read={"databricks": "SELECT c1, factorial(c1) FROM range(-1, 22) AS t(c1)"},
        )

        self.validate_all("SELECT CBRT(27.0)", read={"databricks": "SELECT cbrt(27.0)"})

        self.validate_all("SELECT EXP(0)", read={"databricks": "SELECT exp(0)"})

        self.validate_all("SELECT SIN(0)", read={"databricks": "SELECT sin(0)"})

        self.validate_all("SELECT SINH(0)", read={"databricks": "SELECT sinh(0)"})

        self.validate_all("SELECT COS(PI())", read={"databricks": "SELECT cos(pi())"})

        self.validate_all("SELECT COSH(0)", read={"databricks": "SELECT cosh(0)"})

        self.validate_all("SELECT ACOSH(0)", read={"databricks": "SELECT acosh(0)"})

        self.validate_all("SELECT TAN(0)", read={"databricks": "SELECT tan(0)"})

        self.validate_all("SELECT TANH(0)", read={"databricks": "SELECT tanh(0)"})

        self.validate_all("SELECT COT(1)", read={"databricks": "SELECT cot(1)"})

        self.validate_all("SELECT DEGREES(1)", read={"databricks": "select degrees(1)"})

        self.validate_all("SELECT RADIANS(1)", read={"databricks": "SELECT radians(1)"})

        self.validate_all("SELECT PI()", read={"databricks": "SELECT pi()"})

        self.validate_all("SELECT LN(1)", read={"databricks": "SELECT ln(1)"})

        # DBR treats single-argument LOG(x) as natural log (base e); e6 needs an
        # explicit base, so supply e = 2.718281828459045.
        self.validate_all("SELECT LOG(2.718281828459045, a)", read={"databricks": "SELECT log(a)"})

        # Two-argument LOG(base, value) is passed through unchanged.
        self.validate_all("SELECT LOG(2, 8)", read={"databricks": "SELECT log(2, 8)"})

        # A single-argument LOG parsed as an e6 Log node also gets the base.
        self.validate_identity("SELECT LOG(a)", "SELECT LOG(2.718281828459045, a)")

    def test_string(self):
        self.validate_all(
            "SELECT '%SystemDrive%/Users/John' LIKE '/%SystemDrive/%//Users%' ESCAPE '/'",
            read={
                "databricks": "SELECT '%SystemDrive%/Users/John' like '/%SystemDrive/%//Users%' ESCAPE '/'"
            },
        )

        # In the following test case when argument "Some" is provided in databricks, space is removed after "Some" and it is treated as function
        self.validate_all(
            "SELECT 'Spark' LIKE SOME ('_park', '_ock')",
            read={"databricks": "SELECT 'Spark' LIKE SOME ('_park', '_ock')"},
        )

        self.validate_all(
            """CASE WHEN LOWER(product_name) LIKE '%premium%' OR LOWER(info) LIKE '%premium%' THEN 1 ELSE 0 END""",
            read={
                "databricks": "CASE WHEN LOWER(product_name) LIKE '%premium%' OR LOWER(info) LIKE '%premium%' THEN 1 ELSE 0 END"
            },
        )

        self.validate_all(
            "SELECT ILIKE('Spark', '_PARK')", read={"databricks": "SELECT ilike('Spark', '_PARK')"}
        )

        self.validate_all(
            "SELECT REGEXP_LIKE('%SystemDrive%John', '%SystemDrive%.*')",
            read={"databricks": """SELECT r'%SystemDrive%John' rlike r'%SystemDrive%.*'"""},
        )

        # Getting Assertion Error because of "\"
        # self.validate_all(
        #     """CASE WHEN REGEXP_LIKE(url, '(?i)/products/\\d+') THEN 'Product Page' ELSE 'Other Page' END AS page_type""",
        #     read={
        #         'databricks': """CASE WHEN url RLIKE '(?i)/products/\\d+' THEN 'Product Page' ELSE 'Other Page' END AS page_type"""
        #     }
        # )

        self.validate_all(
            "SELECT LENGTH('Spark SQL ')", read={"databricks": "SELECT length('Spark SQL ')"}
        )

        self.validate_all(
            "SELECT LENGTH('Spark SQL ')", read={"databricks": "SELECT len('Spark SQL ')"}
        )

        self.validate_all(
            "SELECT LENGTH('Spark SQL ')",
            read={"databricks": "SELECT character_length('Spark SQL ')"},
        )

        self.validate_all(
            "SELECT LENGTH('Spark SQL ')", read={"databricks": "SELECT char_length('Spark SQL ')"}
        )

        self.validate_all(
            "SELECT REPLACE('ABCabc' COLLATE UTF8_LCASE, 'abc', 'DEF')",
            read={"databricks": "SELECT replace('ABCabc' COLLATE UTF8_LCASE, 'abc', 'DEF')"},
        )

        self.validate_all(
            "CASE WHEN REPLACE(LOWER(table1), 'fact_', '') != table1 THEN ' WHERE event_date >= DATE_SUB(CURRENT_DATE(), 365)' WHEN REPLACE(LOWER(table1), 'dim_', '') != table1 THEN ' WHERE is_active = TRUE' ELSE '' END",
            read={
                "databricks": "CASE WHEN REPLACE(LCASE(table1), 'fact_', '') != table1 THEN ' WHERE event_date >= DATE_SUB(CURRENT_DATE(), 365)' WHEN REPLACE(LOWER(table1), 'dim_', '') != table1 THEN ' WHERE is_active = TRUE' ELSE '' END"
            },
        )

        self.validate_all(
            "SELECT product_id, UPPER(product_name) AS product_name_upper FROM products WHERE UPPER(product_name) LIKE UPPER('%laptop%')",
            read={
                "databricks": "SELECT product_id, UCASE(product_name) AS product_name_upper FROM products WHERE UCASE(product_name) LIKE UPPER('%laptop%')"
            },
        )

        self.validate_all(
            "SELECT SUBSTRING('Spark SQL', 5, 1)",
            read={"databricks": "SELECT substring('Spark SQL' FROM 5 FOR 1)"},
        )

        self.validate_all(
            "SELECT SUBSTRING('Spark SQL', 5, 1)",
            read={"databricks": "SELECT substring('Spark SQL', 5, 1)"},
        )

        self.validate_all(
            """SELECT email, SUBSTRING(email, LOCATE('@', email) + 1) AS dmn FROM users""",
            read={
                "databricks": "SELECT email, substring(email, locate('@', email) + 1) AS dmn FROM users"
            },
        )

        self.validate_all(
            """SELECT email, SUBSTRING(email, LOCATE('@', email) + 1) AS dmn FROM users""",
            read={
                "databricks": "SELECT email, substr(email, locate('@', email) + 1) AS dmn FROM users"
            },
        )

        self.validate_all(
            "SELECT INITCAP('sPark sql')", read={"databricks": "SELECT initcap('sPark sql')"}
        )

        self.validate_all(
            "SELECT LOCATE('bar', 'abcbarbar', 5)",
            read={"databricks": "SELECT charindex('bar', 'abcbarbar', 5)"},
        )

        self.validate_all(
            "SELECT LOCATE('bar', 'abcbarbar', 5)",
            read={"databricks": "SELECT locate('bar', 'abcbarbar', 5)"},
        )

        self.validate_all(
            "SELECT LOCATE('6', 'e6data-e6data')",
            read={"databricks": "select position('6' in 'e6data-e6data')"},
        )

        self.validate_all(
            "SELECT LEFT('Spark SQL', 3)", read={"databricks": "SELECT left('Spark SQL', 3)"}
        )

        self.validate_all(
            "SELECT RIGHT('Spark SQL', 3)", read={"databricks": "SELECT right('Spark SQL', 3)"}
        )

        self.validate_all(
            "SELECT CONTAINS_SUBSTR('SparkSQL', 'Spark')",
            read={"databricks": "SELECT contains('SparkSQL', 'Spark')"},
        )

        self.validate_all(
            "SELECT LOCATE('SQL', 'SparkSQL')",
            read={"databricks": "SELECT instr('SparkSQL', 'SQL')"},
        )

        self.validate_all(
            "SELECT SOUNDEX('Miller')", read={"databricks": "SELECT soundex('Miller')"}
        )

        self.validate_all(
            "SELECT SPLIT('oneAtwoBthreeC', '[ABC]', 2)",
            read={"databricks": "SELECT split('oneAtwoBthreeC', '[ABC]', 2)"},
        )

        self.validate_all(
            "SPLIT_PART('Hello,world,!', ',', 1)",
            read={"databricks": "split_part('Hello,world,!', ',', 1)"},
        )

        self.validate_all("SELECT REPEAT('a', 4)", read={"databricks": "select repeat('a', 4)"})

        self.validate_all("SELECT ASCII('234')", read={"databricks": "SELECT ascii('234')"})

        self.validate_all(
            "SELECT ENDSWITH('SparkSQL', 'sql')",
            read={"databricks": "SELECT endswith('SparkSQL', 'sql')"},
        )

        self.validate_all(
            "SELECT STARTS_WITH('SparkSQL', 'spark')",
            read={"databricks": "SELECT startswith('SparkSQL', 'spark')"},
        )

        self.validate_all(
            "SELECT LOCATE('6', 'e6data')", read={"databricks": "SELECT STRPOS('e6data','6')"}
        )

        self.validate_all(
            "SELECT LPAD('hi', 1, '??')", read={"databricks": "SELECT lpad('hi', 1, '??')"}
        )

        self.validate_all(
            "SELECT RPAD('hi', 5, 'ab')", read={"databricks": "SELECT rpad('hi', 5, 'ab')"}
        )

        self.validate_all(
            "SELECT REVERSE(ARRAY[2, 1, 4, 3])",
            read={"databricks": "SELECT reverse(array(2, 1, 4, 3))"},
        )

        self.validate_all(
            "SELECT REVERSE('Spark SQL')", read={"databricks": "SELECT reverse('Spark SQL')"}
        )

        self.validate_all(
            "SELECT TO_CHAR(CAST(111.11 AS TIMESTAMP),'$99.9')",
            read={"databricks": "SELECT to_char(111.11, '$99.9')"},
        )

        self.validate_all(
            "SELECT TO_CHAR(CAST(12454 AS TIMESTAMP),'99,999')",
            read={"databricks": "SELECT to_char(12454, '99,999')"},
        )

        self.validate_all(
            "SELECT TO_CHAR(CAST(CAST('2016-04-08' AS DATE) AS TIMESTAMP),'y')",
            read={"databricks": "SELECT to_char(date'2016-04-08', 'y')"},
        )

        self.validate_all(
            "SELECT TO_VARCHAR(1539177637527311044940, 'hex')",
            read={"databricks": "SELECT to_varchar(x'537061726b2053514c', 'hex')"},
        )

        # CONCAT_WS tests - e6 natively supports CONCAT_WS
        # concat_ws(' ', 'Spark', 'SQL') -> 'Spark SQL'
        self.validate_all(
            "SELECT CONCAT_WS(' ', 'Spark', 'SQL')",
            read={"databricks": "SELECT concat_ws(' ', 'Spark', 'SQL')"},
        )

        # concat_ws(',', 'Spark', array('S', 'Q', NULL, 'L'), NULL) -> 'Spark,S,Q,L'
        self.validate_all(
            "SELECT CONCAT_WS(',', 'Spark', ARRAY['S', 'Q', NULL, 'L'], NULL)",
            read={"databricks": "SELECT concat_ws(',', 'Spark', array('S', 'Q', NULL, 'L'), NULL)"},
        )

        # A Postgres-read CONCAT_WS must NOT wrap args in COALESCE(x, '') -- e6's native
        # CONCAT_WS already skips NULLs, so the wrapping would turn a skipped NULL into an
        # included empty string (a~b -> a~~b). Both readers must produce the same output.
        self.validate_all(
            "SELECT CONCAT_WS('~', subscription_key, sku_key) AS entity_id",
            read={
                "postgres": "SELECT concat_ws('~', subscription_key, sku_key) AS entity_id",
                "databricks": "SELECT concat_ws('~', subscription_key, sku_key) AS entity_id",
            },
        )

    def test_to_utf(self):
        self.validate_all(
            "TO_UTF8(x)",
            read={
                "duckdb": "ENCODE(x)",
                "spark": "ENCODE(x, 'utf-8')",
                "databricks": "ENCODE(x, 'utf-8')",
                "presto": "TO_UTF8(x)",
            },
            write={
                "duckdb": "ENCODE(x)",
                "presto": "TO_UTF8(x)",
                "spark": "ENCODE(x, 'utf-8')",
                "databricks": "ENCODE(x, 'utf-8')",
            },
        )

        self.validate_all(
            """SELECT emoji, TO_UTF8(emoji) AS utf8_bytes, LENGTH(TO_UTF8(emoji)) AS byte_length, LENGTH(emoji) AS char_length FROM (VALUES ('🔥'), ('🌍'), ('😊'), ('⚡')) AS t(emoji)""",
            read={
                "spark": "SELECT emoji, ENCODE(emoji, 'utf-8') AS utf8_bytes, LENGTH(ENCODE(emoji, 'utf-8')) AS byte_length, LENGTH(emoji) AS char_length FROM (VALUES ('🔥'), ('🌍'), ('😊'), ('⚡')) AS t(emoji)",
            },
        )

    def test_md5(self):
        self.validate_all(
            "SELECT MD5('E6')",
            read={
                "duckdb": "SELECT MD5('E6')",
                "spark": "SELECT MD5('E6')",
                "databricks": "SELECT MD5('E6')",
                "clickhouse": "SELECT MD5('E6')",
                "presto": "SELECT MD5('E6')",
                "trino": "SELECT MD5('E6')",
                "snowflake": "select MD5_HEX('E6')",
            },
            write={
                "bigquery": "SELECT MD5('E6')",
                "duckdb": "SELECT UNHEX(MD5('E6'))",
                "clickhouse": "SELECT MD5('E6')",
                "presto": "SELECT MD5('E6')",
                "trino": "SELECT MD5('E6')",
                "snowflake": "SELECT MD5('E6')",
                "databricks": "SELECT UNHEX(MD5('E6'))",
            },
        )

    def test_array_prepend_append(self):
        self.validate_all(
            "ARRAY_APPEND(ARRAY[1, 2], 3)",
            read={
                "databricks": "ARRAY_APPEND(ARRAY(1, 2),3)",
                "snowflake": "ARRAY_APPEND(ARRAY_CONSTRUCT(1, 2),3)",
            },
            write={
                "databricks": "ARRAY_APPEND(ARRAY(1, 2), 3)",
                "snowflake": "ARRAY_APPEND([1, 2], 3)",
            },
        )

        self.validate_all(
            "ARRAY_PREPEND(ARRAY[1, 2], 3)",
            read={
                "databricks": "ARRAY_PREPEND(ARRAY(1, 2),3)",
                "snowflake": "ARRAY_PREPEND(ARRAY_CONSTRUCT(1, 2),3)",
            },
            write={
                "databricks": "ARRAY_PREPEND(ARRAY(1, 2), 3)",
                "snowflake": "ARRAY_PREPEND([1, 2], 3)",
            },
        )

        self.validate_all(
            "SELECT ARRAY_APPEND(ARRAY_PREPEND(ARRAY[10, 20], 5 * 2), 100 + 23)",
            read={
                "databricks": "SELECT array_append(array_prepend(array(10, 20), 5 * 2), 100 + 23)",
                "snowflake": "SELECT array_append(array_prepend(array_construct(10, 20), 5 * 2), 100 + 23)",
            },
        )

    def test_array_to_string(self):
        self.validate_all(
            "SELECT ARRAY_JOIN(ARRAY[1, 2, 3], '+')",
            read={
                "snowflake": "SELECT ARRAY_TO_STRING(ARRAY_CONSTRUCT(1,2,3),'+')",
                "databricks": "SELECT ARRAY_JOIN(ARRAY[1, 2, 3], '+')",
            },
            write={
                "snowflake": "SELECT ARRAY_TO_STRING([1, 2, 3], '+')",
                "databricks": "SELECT ARRAY_JOIN(ARRAY(1, 2, 3), '+')",
            },
        )

        self.validate_all(
            "SELECT ARRAY_JOIN(ARRAY[1, 2, 3, NULL], '+', '@')",
            read={
                "databricks": "SELECT ARRAY_JOIN(ARRAY[1, 2, 3, NULL], '+', '@')",
            },
        )

    def test_date_time(self):
        self.validate_all("SELECT NOW()", read={"databricks": "SELECT now()"})

        self.validate_all(
            "SELECT event_string, CAST(SUBSTRING(event_string, 1, 10) AS DATE) AS event_date FROM events",
            read={
                "databricks": "SELECT event_string, date(substring(event_string, 1, 10)) AS event_date FROM events"
            },
        )

        self.validate_all(
            "SELECT CAST('2020-04-30 12:25:13.45' AS TIMESTAMP)",
            read={"databricks": "SELECT timestamp('2020-04-30 12:25:13.45')"},
        )

        self.validate_all(
            "SELECT TO_DATE('2016-12-31', 'y-MM-dd')",
            read={"databricks": "SELECT to_date('2016-12-31', 'yyyy-MM-dd')"},
        )

        self.validate_all(
            "SELECT TO_DATE('2016-12-31', 'y-m-d')",
            read={"databricks": "SELECT to_date('2016-12-31', '%y-%m-%d')"},
        )

        self.validate_all(
            "SELECT TO_TIMESTAMP('2016-12-31', 'y-MM-dd')",
            read={"databricks": "SELECT to_timestamp('2016-12-31', 'yyyy-MM-dd')"},
        )

        self.validate_all(
            "SELECT TO_TIMESTAMP_NTZ('1997-09-06 12:29:34')",
            read={"databricks": "select to_timestamp_ntz('1997-09-06 12:29:34')"},
        )

        # This transpilation is incorrect as format is not considered.
        self.validate_all(
            "SELECT FORMAT_TIMESTAMP(FROM_UNIXTIME(0), 'y-MM-dd HH:mm:ss')",
            read={"databricks": "SELECT from_unixtime(0, 'yyyy-MM-dd HH:mm:ss')"},
        )

        self.validate_all(
            "SELECT DATE_TRUNC('YEAR', '2015-03-05T09:32:05.359')",
            read={"databricks": "SELECT date_trunc('YEAR', '2015-03-05T09:32:05.359')"},
        )

        self.validate_all(
            "SELECT DATE_TRUNC('MM', '2015-03-05T09:32:05.359')",
            read={"databricks": "SELECT date_trunc('MM', '2015-03-05T09:32:05.359')"},
        )

        self.validate_all(
            "SELECT DATE_TRUNC('WEEK', '2019-08-04')",
            read={"databricks": "SELECT trunc('2019-08-04', 'week')"},
        )

        self.validate_all(
            "SELECT DATE_ADD('YEAR', 5, CAST('2000-08-05' AS DATE))",
            read={"databricks": "select date_add('year', 5, cast('2000-08-05' as date))"},
        )

        # Java default: 2-arg DBR DATE_ADD always converts to 3-arg with DAY filled in
        # (preserves prior behavior).
        self.validate_all(
            "SELECT DATE_ADD('DAY', 2, CURRENT_TIMESTAMP)",
            read={"databricks": "SELECT DATE_ADD(CURRENT_TIMESTAMP, 2)"},
        )

        self.validate_all(
            "SELECT DATE_DIFF('YEAR', '2021-01-01', '2022-03-28')",
            read={"databricks": """SELECT date_diff("YEAR", '2021-01-01', '2022-03-28')"""},
        )

        self.validate_all(
            "SELECT DATE_DIFF('DAY', '2009-07-30', '2009-07-31')",
            read={"databricks": "SELECT datediff('2009-07-31', '2009-07-30')"},
        )

        self.validate_all(
            "SELECT TIMESTAMP_ADD('MONTH', -1, CAST('2022-03-31 00:00:00' AS TIMESTAMP))",
            read={"databricks": "SELECT timestampadd(MONTH, -1, TIMESTAMP'2022-03-31 00:00:00')"},
        )

        self.validate_all(
            "SELECT TIMESTAMP_DIFF('YEAR', CAST('2021-01-01' AS DATE), CAST('1900-03-28' AS DATE))",
            read={"databricks": "SELECT timestampdiff(YEAR, DATE'2021-01-01', DATE'1900-03-28')"},
        )

        self.validate_all(
            "SELECT EXTRACT(YEAR FROM CAST('2019-08-12 01:00:00.123456' AS TIMESTAMP))",
            read={"databricks": "SELECT extract(YEAR FROM TIMESTAMP '2019-08-12 01:00:00.123456')"},
        )

        self.validate_all(
            "SELECT EXTRACT(DAY FROM CAST('2019-08-12' AS DATE))",
            read={"databricks": "SELECT date_part('day', DATE'2019-08-12')"},
        )

        self.validate_all(
            "SELECT YEAR(TO_DATE('2008-02-20'))", read={"databricks": "SELECT year('2008-02-20')"}
        )

        self.validate_all(
            "SELECT MONTH(TO_DATE('2008-02-20'))", read={"databricks": "SELECT month('2008-02-20')"}
        )

        self.validate_all(
            "SELECT DAYS(TO_DATE('2016-07-30'))", read={"databricks": "SELECT DAY('2016-07-30')"}
        )

        self.validate_all(
            "SELECT LAST_DAY(CAST('2009-01-12' AS DATE))",
            read={"databricks": "SELECT last_day('2009-01-12')"},
        )

        self.validate_all(
            "SELECT DAYNAME(CAST('2024-11-01' AS DATE))",
            read={"databricks": "SELECT dayname(DATE'2024-11-01')"},
        )

        self.validate_all(
            "SELECT HOUR('2009-07-30 12:58:59')",
            read={"databricks": "SELECT hour('2009-07-30 12:58:59')"},
        )

        self.validate_all(
            "SELECT MINUTE('2009-07-30 12:58:59')",
            read={"databricks": "SELECT minute('2009-07-30 12:58:59')"},
        )

        self.validate_all(
            "SELECT SECOND('2009-07-30 12:58:59')",
            read={"databricks": "SELECT second('2009-07-30 12:58:59')"},
        )

        self.validate_all(
            "SELECT DAYOFWEEK(TO_DATE('2009-07-30'))",
            read={"databricks": "SELECT dayofweek('2009-07-30')"},
        )

        self.validate_all(
            "SELECT WEEKOFYEAR(TO_DATE('2008-02-20'))",
            read={"databricks": "SELECT weekofyear('2008-02-20')"},
        )

        self.validate_all(
            "SELECT DATE_SUB('2016-07-30', 1)",
            read={"databricks": "SELECT date_sub('2016-07-30', 1)"},
        )

        self.validate_all(
            "SELECT FORMAT_TIMESTAMP(CAST('2024-08-26 22:38:11' AS TIMESTAMP), 'm-d-y H')",
            read={
                "databricks": "select date_format(cast('2024-08-26 22:38:11' as timestamp), '%m-%d-%Y %H')"
            },
        )

        # EEEE (full weekday name) should be preserved in transpilation
        self.validate_all(
            "SELECT FORMAT_DATE(CAST(CURRENT_TIMESTAMP AS TIMESTAMP), 'dd MMMM, EEEE') AS \"formatted_date\"",
            read={
                "databricks": "select DATE_FORMAT(current_timestamp, 'dd MMMM, EEEE') AS `formatted_date`"
            },
        )

        # EEE (abbreviated weekday name) should be preserved
        self.validate_all(
            "SELECT FORMAT_DATE(CAST(CURRENT_TIMESTAMP AS TIMESTAMP), 'dd MMM, EEE')",
            read={"databricks": "select DATE_FORMAT(current_timestamp, 'dd MMM, EEE')"},
        )

        # 'a' (AM/PM marker) should map to the E6 'a' token, not leak as strftime %p
        self.validate_all(
            "SELECT FORMAT_TIMESTAMP(CAST('2024-03-06 13:27:25' AS TIMESTAMP), 'M/d/y h:mm:ss a')",
            read={
                "databricks": "SELECT DATE_FORMAT(CAST('2024-03-06 13:27:25' AS TIMESTAMP), 'M/d/yyyy h:mm:ss a')"
            },
        )

    def test_next_day(self):
        """Test NEXT_DAY transpilation from Databricks to E6."""
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="databricks", write="e6", from_dialect="databricks")[
                0
            ]

        # 2-letter abbreviation
        self.assertEqual(
            transpile("SELECT NEXT_DAY('2015-01-14', 'TU')"),
            "SELECT CAST(DATE_ADD('2015-01-14', MOD((3 - DAYOFWEEK('2015-01-14') + 6), 7) + 1) AS DATE)",
        )

        # Full day name
        self.assertEqual(
            transpile("SELECT NEXT_DAY('2023-12-25', 'MONDAY')"),
            "SELECT CAST(DATE_ADD('2023-12-25', MOD((2 - DAYOFWEEK('2023-12-25') + 6), 7) + 1) AS DATE)",
        )

        # 3-letter abbreviation
        self.assertEqual(
            transpile("SELECT NEXT_DAY('2015-01-14', 'SAT')"),
            "SELECT CAST(DATE_ADD('2015-01-14', MOD((7 - DAYOFWEEK('2015-01-14') + 6), 7) + 1) AS DATE)",
        )

        # Same day: should skip to next week (7 days)
        self.assertEqual(
            transpile("SELECT NEXT_DAY('2023-12-31', 'SUNDAY')"),
            "SELECT CAST(DATE_ADD('2023-12-31', MOD((1 - DAYOFWEEK('2023-12-31') + 6), 7) + 1) AS DATE)",
        )

        # Column reference
        self.assertEqual(
            transpile("SELECT NEXT_DAY(date_col, 'FR')"),
            "SELECT CAST(DATE_ADD(date_col, MOD((6 - DAYOFWEEK(date_col) + 6), 7) + 1) AS DATE)",
        )

        # Case insensitive
        self.assertEqual(
            transpile("SELECT NEXT_DAY('2023-12-31', 'wed')"),
            "SELECT CAST(DATE_ADD('2023-12-31', MOD((4 - DAYOFWEEK('2023-12-31') + 6), 7) + 1) AS DATE)",
        )

    def test_conditional_expression(self):
        self.validate_all(
            "SELECT SUM(COALESCE(CASE WHEN performance_rating > 7 THEN 1 END, 0))",
            read={
                "databricks": "SELECT SUM(COALESCE( CASE WHEN performance_rating > 7 THEN 1 END, 0 ))"
            },
        )

        self.validate_all("SELECT NULLIF(12, NULL)", read={"databricks": "select nullif(12, null)"})

        self.validate_all("SELECT NULLIF(12, 12)", read={"databricks": "select nullif(12, 12)"})

        self.validate_all(
            "SELECT GREATEST(100, 12, 23, 1999, 2)",
            read={"databricks": "select greatest(100, 12, 23, 1999, 2)"},
        )

        self.validate_all(
            "SELECT LEAST(100, 12, 23, 1999, 2)",
            read={"databricks": "select least(100, 12, 23, 1999, 2)"},
        )

        self.validate_all("SELECT NVL(NULL, 2)", read={"databricks": "SELECT nvl(NULL, 2)"})

        self.validate_all("SELECT NVL(3, 2)", read={"databricks": "SELECT nvl(3, 2)"})

        self.validate_all("SELECT NVL2(NULL, 2, 1)", read={"databricks": "SELECT nvl2(NULL, 2, 1)"})

        self.validate_all(
            "SELECT NVL2('spark', 2, 1)", read={"databricks": "SELECT nvl2('spark', 2, 1)"}
        )

        self.validate_all(
            "SELECT TRY_CAST('45.6789' AS DOUBLE)",
            read={"databricks": "select try_cast('45.6789' AS double)"},
        )

    def test_window_funcs(self):
        self.validate_all(
            "SELECT a, b, DENSE_RANK() OVER (PARTITION BY a ORDER BY b), RANK() OVER (PARTITION BY a ORDER BY b), ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) FROM (VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1)) AS tab(a, b)",
            read={
                "databricks": "SELECT a, b, dense_rank() OVER(PARTITION BY a ORDER BY b), rank() OVER(PARTITION BY a ORDER BY b), row_number() OVER(PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1), ('A2', 3), ('A1', 1) tab(a, b)"
            },
        )

        self.validate_all(
            "SELECT a, b, NTILE(2) OVER (PARTITION BY a ORDER BY b) FROM (VALUES ('A1', 2), ('A1', 1))",
            read={
                "databricks": "SELECT a, b, ntile(2) OVER (PARTITION BY a ORDER BY b) FROM VALUES ('A1', 2), ('A1', 1)"
            },
        )

        self.validate_all(
            "SELECT FIRST_VALUE(col) IGNORE NULLS FROM (VALUES (NULL), (5), (20)) AS tab(col)",
            read={
                "databricks": "SELECT first_value(col, true) FROM VALUES (NULL), (5), (20) AS tab(col)"
            },
        )

        self.validate_all(
            "SELECT ARRAY_AGG(DISTINCT col) FROM (VALUES (1), (2), (NULL), (1)) AS tab(col)",
            read={
                "databricks": "SELECT collect_list(DISTINCT col) FROM VALUES (1), (2), (NULL), (1) AS tab(col)"
            },
        )

        self.validate_all(
            "SELECT FIRST_VALUE(col) FILTER(WHERE col > 5) FROM (VALUES (5), (20)) AS tab(col)",
            read={
                "databricks": "SELECT first_value(col) FILTER (WHERE col > 5) FROM VALUES (5), (20) AS tab(col)"
            },
        )

        # self.validate_all(
        #     "SELECT LAST_VALUE(col) FILTER(WHERE col > 5) FROM (VALUES (5), (20)) AS tab(col)",
        #     read={
        #         'databricks': "SELECT last_value(col) FILTER (WHERE col > 5) FROM VALUES (5), (20) AS tab(col)"
        #     }
        # )
        #
        self.validate_all(
            "SELECT a, b, LEAD(b) OVER (PARTITION BY a ORDER BY b)",
            read={"databricks": "SELECT a, b, lead(b) OVER (PARTITION BY a ORDER BY b)"},
        )

        self.validate_all(
            "SELECT a, b, LAG(b) OVER (PARTITION BY a ORDER BY b)",
            read={"databricks": "SELECT a, b, lag(b) OVER (PARTITION BY a ORDER BY b)"},
        )

        self.validate_all(
            "SELECT 1 IN (SELECT * FROM (VALUES (1), (2)))",
            read={"databricks": "SELECT 1 IN (SELECT * FROM VALUES(1), (2))"},
        )

        self.validate_all(
            "SELECT (1, 2) IN ((1, 2), (2, 3))",
            read={"databricks": "SELECT (1, 2) IN ((1, 2), (2, 3))"},
        )

        self.validate_all(
            "SELECT * FROM table WHERE \"Date\" BETWEEN '2025-11-08' AND '2025-11-14'",
            read={"databricks": "SELECT * FROM table WHERE `Date` IN ('2025-11-08 to 2025-11-14')"},
        )

    def test_order_by_nulls_preserved(self):
        """ORDER BY null handling. Existing behavior is preserved -- an explicit ASC/DESC still
        renders its (normalized) NULLS placement -- and, additionally, an explicit NULLS
        FIRST/LAST written with no ASC/DESC is now kept instead of dropped (the reported bug).
        A bare ORDER BY with no NULLS clause still emits none. This relies on the parser
        recording, via meta["explicitly_null_ordered"], whether the source actually wrote a
        NULLS clause (nulls_first alone is normalized to the dialect default).
        """
        import sqlglot

        def to_e6(sql, read="databricks"):
            return sqlglot.transpile(sql, read=read, write="e6", from_dialect=read)[0]

        # the reported case: explicit NULLS LAST on ordinal keys, no direction -> preserved
        self.assertEqual(
            to_e6("SELECT v, tie FROM t ORDER BY 1 NULLS LAST, 2 NULLS LAST"),
            "SELECT v, tie FROM t ORDER BY 1 NULLS LAST, 2 NULLS LAST",
        )
        # explicit NULLS LAST kept for ordinal and column keys
        self.assertEqual(
            to_e6("SELECT v FROM t ORDER BY 1 NULLS LAST"), "SELECT v FROM t ORDER BY 1 NULLS LAST"
        )
        self.assertEqual(
            to_e6("SELECT v FROM t ORDER BY v NULLS LAST"), "SELECT v FROM t ORDER BY v NULLS LAST"
        )
        # an explicit NULLS FIRST with no direction is likewise kept
        self.assertEqual(
            to_e6("SELECT v FROM t ORDER BY v NULLS FIRST"),
            "SELECT v FROM t ORDER BY v NULLS FIRST",
        )
        # a plain ORDER BY (incl. a window) gains no NULLS clause
        self.assertEqual(to_e6("SELECT v FROM t ORDER BY 1"), "SELECT v FROM t ORDER BY 1")
        self.assertEqual(
            to_e6("SELECT a, b, LAG(b) OVER (ORDER BY b) FROM t"),
            "SELECT a, b, LAG(b) OVER (ORDER BY b) FROM t",
        )
        # existing behavior preserved: an explicit ASC/DESC still renders its NULLS placement
        self.assertEqual(
            to_e6("SELECT v FROM t ORDER BY 1 ASC"), "SELECT v FROM t ORDER BY 1 ASC NULLS FIRST"
        )
        self.assertEqual(
            to_e6("SELECT v FROM t ORDER BY 1 DESC"), "SELECT v FROM t ORDER BY 1 DESC NULLS LAST"
        )
        self.assertEqual(
            to_e6("SELECT v FROM t ORDER BY 1 DESC NULLS FIRST"),
            "SELECT v FROM t ORDER BY 1 DESC NULLS FIRST",
        )
        # postgres source: no NULLS added to a plain ORDER BY; an explicit one is preserved
        self.assertEqual(
            to_e6("SELECT c FROM t ORDER BY c", "postgres"), "SELECT c FROM t ORDER BY c"
        )
        self.assertEqual(
            to_e6("SELECT c FROM t ORDER BY c NULLS FIRST", "postgres"),
            "SELECT c FROM t ORDER BY c NULLS FIRST",
        )

    def test_statistical_funcs(self):
        self.validate_all(
            "SELECT STDDEV(DISTINCT col) FROM (VALUES (1), (2), (3), (3)) AS tab(col)",
            read={
                "databricks": "SELECT stddev(DISTINCT col) FROM VALUES (1), (2), (3), (3) AS tab(col)"
            },
        )

        self.validate_all(
            "SELECT STDDEV_POP(DISTINCT col) FROM (VALUES (1), (2), (3), (3)) AS tab(col)",
            read={
                "databricks": "SELECT stddev_pop(DISTINCT col) FROM VALUES (1), (2), (3), (3) AS tab(col)"
            },
        )

        self.validate_all(
            "SELECT PERCENTILE_CONT(ARRAY[0.5, 0.4, 0.1]) WITHIN GROUP (ORDER BY col)",
            read={
                "databricks": "SELECT percentile_cont(array(0.5, 0.4, 0.1)) WITHIN GROUP (ORDER BY col)"
            },
        )

        self.validate_all(
            "SELECT PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY col) FROM (VALUES (0), (6), (6), (7), (9), (10)) AS tab(col)",
            read={
                "databricks": "SELECT percentile_cont(0.50) WITHIN GROUP (ORDER BY col) FROM VALUES (0), (6), (6), (7), (9), (10) AS tab(col)"
            },
        )

        # Additional STDDEV tests from multiple dialects
        self.validate_all(
            "SELECT STDDEV(col) FROM (VALUES (1), (2), (3), (4)) AS tab(col)",
            read={
                "databricks": "SELECT stddev(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
                "snowflake": "SELECT STDDEV(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
                "postgres": "SELECT STDDEV(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
            },
        )
        self.validate_all(
            "SELECT STDDEV_SAMP(col) FROM (VALUES (1), (2), (3), (4)) AS tab(col)",
            read={
                "databricks": "SELECT stddev_samp(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
                "snowflake": "SELECT STDDEV_SAMP(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
                "postgres": "SELECT STDDEV_SAMP(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
            },
        )

        # COVAR_SAMP tests from multiple dialects
        self.validate_all(
            "SELECT COVAR_SAMP(x, y) FROM (VALUES (1, 10), (2, 20), (3, 30)) AS tab(x, y)",
            read={
                "databricks": "SELECT covar_samp(x, y) FROM VALUES (1, 10), (2, 20), (3, 30) AS tab(x, y)",
                "snowflake": "SELECT COVAR_SAMP(x, y) FROM VALUES (1, 10), (2, 20), (3, 30) AS tab(x, y)",
                "postgres": "SELECT COVAR_SAMP(x, y) FROM VALUES (1, 10), (2, 20), (3, 30) AS tab(x, y)",
            },
        )

        # VARIANCE_SAMP tests from multiple dialects
        self.validate_all(
            "SELECT VARIANCE_SAMP(col) FROM (VALUES (1), (2), (3), (4), (5)) AS tab(col)",
            read={
                "databricks": "SELECT variance_samp(col) FROM VALUES (1), (2), (3), (4), (5) AS tab(col)",
                "snowflake": "SELECT VARIANCE_SAMP(col) FROM VALUES (1), (2), (3), (4), (5) AS tab(col)",
            },
        )
        self.validate_all(
            "SELECT VARIANCE_SAMP(DISTINCT col) FROM (VALUES (1), (2), (2), (3), (3), (3)) AS tab(col)",
            read={
                "databricks": "SELECT variance_samp(DISTINCT col) FROM VALUES (1), (2), (2), (3), (3), (3) AS tab(col)"
            },
        )

        # VAR_SAMP tests from multiple dialects
        self.validate_all(
            "SELECT VAR_SAMP(col) FROM (VALUES (1), (2), (3), (4)) AS tab(col)",
            read={
                "databricks": "SELECT var_samp(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
                "snowflake": "SELECT VAR_SAMP(col) FROM VALUES (1), (2), (3), (4) AS tab(col)",
            },
        )

    def test_unixtime_functions(self):
        self.validate_all(
            "FORMAT_TIMESTAMP(X, 'y')",
            read={
                "databricks": "FROM_UNIXTIME(UNIX_TIMESTAMP(X), 'yyyy')",
            },
        )

        self.validate_all(
            "FROM_UNIXTIME(A)",
            read={
                "databricks": "FROM_UNIXTIME(A)",
            },
        )

        self.validate_all(
            "FORMAT_TIMESTAMP(FROM_UNIXTIME(A), 'y')",
            read={
                "databricks": "FROM_UNIXTIME(A, 'yyyy')",
            },
        )

        self.validate_all(
            "SELECT TO_UNIX_TIMESTAMP(PARSE_DATETIME('%Y-%m-%d', '2016-04-08')) / 1000",
            read={"databricks": "SELECT unix_timestamp('2016-04-08', 'yyyy-MM-dd')"},
        )

        self.validate_all(
            "SELECT TO_UNIX_TIMESTAMP(CAST('2016-04-08' AS TIMESTAMP)) / 1000",
            read={"databricks": "SELECT to_unix_timestamp('2016-04-08')"},
        )

        self.validate_all(
            "SELECT TO_UNIX_TIMESTAMP(CAST(A AS TIMESTAMP)) / 1000",
            read={"databricks": "SELECT UNIX_TIMESTAMP(A)", "trino": "SELECT TO_UNIXTIME(A)"},
            write={
                "databricks": "SELECT TO_UNIX_TIMESTAMP(CAST(A AS TIMESTAMP)) / 1000",
                "snowflake": "SELECT EXTRACT(epoch_second FROM CAST(A AS TIMESTAMP)) / 1000",
            },
        )

        self.validate_all(
            "SELECT TO_UNIX_TIMESTAMP(CAST(CURRENT_TIMESTAMP AS TIMESTAMP)) / 1000",
            read={"databricks": "SELECT UNIX_TIMESTAMP()"},
        )

        self.validate_all(
            "SELECT * FROM events WHERE event_time >= TO_UNIX_TIMESTAMP(PARSE_DATETIME('%Y-%m-%d', '2023-01-01')) / 1000 AND event_time < TO_UNIX_TIMESTAMP(PARSE_DATETIME('%Y-%m-%d', '2023-02-01')) / 1000",
            read={
                "databricks": "SELECT * FROM events WHERE event_time >= unix_timestamp('2023-01-01', 'yyyy-MM-dd') AND event_time < unix_timestamp('2023-02-01', 'yyyy-MM-dd')"
            },
        )

        self.validate_all(
            "SELECT TO_UNIX_TIMESTAMP(PARSE_DATETIME('%Y-%m-%d %h:%i:%S', '2016-04-08 12:10:15')) / 1000",
            read={
                "databricks": "SELECT to_unix_timestamp('2016-04-08 12:10:15', 'yyyy-LL-dd hh:mm:ss')"
            },
        )

    def test_unix_timestamp_native_executor(self):
        # With E6_EXECUTOR_TYPE=native, TO_UNIX_TIMESTAMP is emitted without /1000
        # because NE already returns seconds. Default (java) keeps the /1000 divisor.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            # no-format branch
            self.validate_all(
                "SELECT TO_UNIX_TIMESTAMP(CAST(A AS TIMESTAMP))",
                read={"databricks": "SELECT UNIX_TIMESTAMP(A)"},
            )
            # format branch: native has no PARSE_DATETIME, so the format is passed
            # directly as TO_UNIX_TIMESTAMP's 2nd arg (Spark-style pattern) instead.
            self.validate_all(
                "SELECT TO_UNIX_TIMESTAMP('2016-04-08', 'yyyy-MM-dd')",
                read={"databricks": "SELECT unix_timestamp('2016-04-08', 'yyyy-MM-dd')"},
            )
            # reported case: from_unixtime(unix_timestamp(col, 'yyyyMMdd'))
            self.validate_all(
                'SELECT FROM_UNIXTIME(TO_UNIX_TIMESTAMP("t"."day_id", \'yyyyMMdd\'))',
                read={
                    "databricks": "SELECT from_unixtime(unix_timestamp(`t`.`day_id`, 'yyyyMMdd'))"
                },
            )
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (flag unset) -> java behavior, /1000 preserved
        self.validate_all(
            "SELECT TO_UNIX_TIMESTAMP(CAST(A AS TIMESTAMP)) / 1000",
            read={"databricks": "SELECT UNIX_TIMESTAMP(A)"},
        )

    def test_to_timestamp_native_executor(self):
        # With E6_EXECUTOR_TYPE=native, a Databricks TO_TIMESTAMP format is kept verbatim
        # and its inner quotes are doubled.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            self.assertEqual(
                parse_one(
                    """SELECT to_timestamp(d, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS")""", read="databricks"
                ).sql(dialect="e6", from_dialect="databricks"),
                "SELECT TO_TIMESTAMP(d, 'yyyy-MM-dd''T''HH:mm:ss.SSSSSS')",
            )
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

    def test_databricks_native_passthrough(self):
        # With E6_EXECUTOR_TYPE=native, Databricks functions that the planner resolves and the
        # native executor implements are emitted as written instead of being rewritten.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            for sql in (
                "SELECT ARRAY_SIZE(a)",
                "SELECT ENCODE(s, 'UTF-16')",
                "SELECT INSTR(s, 'x')",
                "SELECT LOG10(x)",
                "SELECT LOG2(x)",
                "SELECT MAP_FROM_ARRAYS(ks, vs)",
                "SELECT NEXT_DAY(d, 'MON')",
                "SELECT NEXT_DAY(d, dow)",
                "SELECT SPACE(3)",
                "SELECT TIMESTAMP_SECONDS(x)",
                "SELECT TIMESTAMP_MILLIS(x)",
                "SELECT TIMESTAMP_MICROS(x)",
                "SELECT FROM_UNIXTIME(x, 'yyyy-MM-dd HH:mm:ss')",
            ):
                with self.subTest(sql=sql):
                    self.validate_all(sql, read={"databricks": sql})

            self.validate_all(
                "SELECT TO_UTC_TIMESTAMP(CAST(ts AS TIMESTAMP), 'Asia/Kolkata')",
                read={"databricks": "SELECT to_utc_timestamp(ts, 'Asia/Kolkata')"},
            )
            self.validate_all(
                "SELECT FROM_UNIXTIME(x, 'yyyy-MM-dd''T''HH:mm')",
                read={"databricks": """SELECT from_unixtime(x, "yyyy-MM-dd'T'HH:mm")"""},
            )
            # Other spellings of the same nodes keep their e6 form.
            self.validate_all("SELECT SIZE(a)", read={"databricks": "SELECT size(a)"})
            self.validate_all("SELECT LOG(10, x)", read={"databricks": "SELECT log(10, x)"})
            self.validate_all("SELECT LOCATE('x', s)", read={"databricks": "SELECT locate('x', s)"})
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (java) keeps the e6 rewrites.
        self.validate_all("SELECT SIZE(a)", read={"databricks": "SELECT array_size(a)"})
        self.validate_all("SELECT TO_UTF8(s)", read={"databricks": "SELECT encode(s, 'UTF-16')"})
        self.validate_all("SELECT LOG(10, x)", read={"databricks": "SELECT log10(x)"})

    def test_databricks_mod_precedence(self):
        # Databricks binds % like * and /: tighter than + and -, left to right with * and /
        self.validate_all("SELECT a - MOD(b, 7)", read={"databricks": "SELECT a - b % 7"})
        self.validate_all("SELECT a + MOD(b, 7) = 0", read={"databricks": "SELECT a + b % 7 = 0"})
        self.validate_all("SELECT MOD(a * b, 7)", read={"databricks": "SELECT a * b % 7"})
        self.validate_all("SELECT MOD(a, 7) * b", read={"databricks": "SELECT a % 7 * b"})
        self.validate_all("SELECT MOD((a - b), 7)", read={"databricks": "SELECT (a - b) % 7"})

    def test_date_add_native_executor(self):
        # With E6_EXECUTOR_TYPE=native, preserve DBR DATE_ADD arity:
        # 2-arg DATE_ADD(date, n) returns DATE -> emit e6 2-arg form;
        # 3-arg DATE_ADD(unit, n, ts) returns TIMESTAMP -> emit e6 3-arg form.
        # Default (java) collapses both to 3-arg, matching prior behavior.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            self.validate_all(
                "SELECT DATE_ADD(CURRENT_TIMESTAMP, 2)",
                read={"databricks": "SELECT DATE_ADD(CURRENT_TIMESTAMP, 2)"},
            )
            self.validate_all(
                "SELECT DATE_ADD(CURRENT_TIMESTAMP, 2)",
                read={"databricks": "SELECT DATEADD(CURRENT_TIMESTAMP, 2)"},
            )
            self.validate_all(
                "SELECT DATE_ADD('DAY', 2, CURRENT_TIMESTAMP)",
                read={"databricks": "SELECT DATE_ADD('DAY', 2, CURRENT_TIMESTAMP)"},
            )
            # 2-arg DATE_ADD(date, n) rejects a BIGINT count on e6 -> cast to INT
            self.validate_all(
                "SELECT DATE_ADD(d, CAST(MOD(x, 7) AS INT))",
                read={"databricks": "SELECT DATE_ADD(d, x % 7)"},
            )
            self.validate_all(
                "SELECT DATE_ADD(d, CAST(n AS INT))",
                read={"databricks": "SELECT DATE_ADD(d, n)"},
            )
            # a literal count needs no cast
            self.validate_all("SELECT DATE_ADD(d, 2)", read={"databricks": "SELECT DATE_ADD(d, 2)"})
            self.validate_all(
                "SELECT DATE_ADD(d, -3)", read={"databricks": "SELECT DATE_ADD(d, -3)"}
            )
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (java): 2-arg DBR converts to 3-arg with DAY filled in
        self.validate_all(
            "SELECT DATE_ADD('DAY', 2, CURRENT_TIMESTAMP)",
            read={"databricks": "SELECT DATE_ADD(CURRENT_TIMESTAMP, 2)"},
        )

    def test_with_rollup_native_executor(self):
        # e6 has no GROUP BY ... WITH ROLLUP / WITH CUBE: with E6_EXECUTOR_TYPE=native they
        # become the equivalent ROLLUP(...) / CUBE(...) over the group-by columns.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            self.validate_all(
                "SELECT a, b, COUNT(*) FROM t GROUP BY ROLLUP (a, b)",
                read={"databricks": "SELECT a, b, count(*) FROM t GROUP BY a, b WITH ROLLUP"},
            )
            self.validate_all(
                "SELECT a, b, COUNT(*) FROM t GROUP BY CUBE (a, b)",
                read={"databricks": "SELECT a, b, count(*) FROM t GROUP BY a, b WITH CUBE"},
            )
            self.validate_all(
                "SELECT a, COUNT(*) FROM t GROUP BY ROLLUP (1)",
                read={"databricks": "SELECT a, count(*) FROM t GROUP BY 1 WITH ROLLUP"},
            )
            # already-valid forms are unchanged
            self.validate_all(
                "SELECT a, b, COUNT(*) FROM t GROUP BY a, ROLLUP (b)",
                read={"databricks": "SELECT a, b, count(*) FROM t GROUP BY a, ROLLUP(b)"},
            )
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (java): unchanged
        self.validate_all(
            "SELECT a, COUNT(*) FROM t GROUP BY a WITH ROLLUP",
            read={"databricks": "SELECT a, count(*) FROM t GROUP BY a WITH ROLLUP"},
        )

    def test_databricks_explain(self):
        # A Databricks EXPLAIN [EXTENDED|CODEGEN|COST|FORMATTED] <query> keeps its query in the
        # AST, so the query is transpiled like on its own; the Databricks-only style is dropped
        self.validate_all(
            "EXPLAIN SELECT DATE_TRUNC('DAY', TO_TIMESTAMP(date, 'MM/dd/y')) \"time\" FROM t GROUP BY 1",
            read={
                "databricks": "EXPLAIN SELECT date_trunc('day', to_timestamp(date, 'MM/dd/yyyy')) AS time FROM t GROUP BY 1"
            },
        )
        self.validate_all(
            'EXPLAIN WITH x AS (SELECT DATE_DIFF(\'DAY\', s, e) AS d FROM "db"."t") SELECT d FROM x',
            read={
                "databricks": "explain formatted WITH x AS (SELECT datediff(day, s, e) AS d FROM `db`.`t`) SELECT d FROM x"
            },
        )

        # Other dialects still write it back verbatim, and a bare or unparseable EXPLAIN stays a Command
        query = "EXPLAIN EXTENDED SELECT a AS time FROM `db`.`t`"
        self.assertEqual(parse_one(query, read="databricks").sql("databricks"), query)
        self.assertEqual(parse_one("EXPLAIN", read="databricks").sql("e6"), "EXPLAIN")
        self.assertEqual(
            parse_one("EXPLAIN SELECT (", read="databricks").sql("e6"), "EXPLAIN SELECT ("
        )

    def test_get_json_object_native_executor(self):
        # E6 supports GET_JSON_OBJECT with Databricks' results, while its JSON_EXTRACT returns
        # JSON text (quoted strings): with E6_EXECUTOR_TYPE=native a Databricks
        # get_json_object is kept as is. Nothing else changes.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            self.validate_all(
                "SELECT GET_JSON_OBJECT(j, '$.status') FROM t WHERE GET_JSON_OBJECT(j, '$.status') = 'ok'",
                read={
                    "databricks": "SELECT get_json_object(j, '$.status') FROM t WHERE get_json_object(j, '$.status') = 'ok'"
                },
            )
            self.validate_all(
                "SELECT GET_JSON_OBJECT(j, '$.arr[2].x')",
                read={"databricks": "SELECT get_json_object(j, '$.arr[2].x')"},
            )
            # only a source GET_JSON_OBJECT is kept
            self.validate_all(
                "SELECT JSON_EXTRACT(j, '$.a')",
                read={"databricks": "SELECT json_extract(j, '$.a')"},
            )
            self.validate_all("SELECT j:status", read={"databricks": "SELECT j:status"})
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (java): unchanged
        self.validate_all(
            "SELECT JSON_EXTRACT(j, '$.status')",
            read={"databricks": "SELECT get_json_object(j, '$.status')"},
        )

    def test_date_format_native_executor(self):
        # With E6_EXECUTOR_TYPE=native, TimeToStr is emitted as DATE_FORMAT
        # (native implements DATE_FORMAT, not FORMAT_DATE/FORMAT_TIMESTAMP).
        # Default (java) keeps the FORMAT_DATE/FORMAT_TIMESTAMP split. Argument
        # order is unchanged in both cases; only the function name differs.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            # date-only format
            self.validate_all(
                "SELECT DATE_FORMAT(d, 'yyyy-MM-dd')",
                read={"presto": "SELECT DATE_FORMAT(d, 'yyyy-MM-dd')"},
            )
            # For a Databricks source on native, the format is preserved verbatim
            # (native uses Java SimpleDateFormat, same as Databricks): yyyy stays yyyy
            # and the AM/PM 'a' is kept, rather than the lossy e6 conversion.
            self.validate_all(
                "SELECT DATE_FORMAT(CAST(d AS TIMESTAMP), 'yyyy-MM-dd HH:mm:ss')",
                read={"databricks": "SELECT DATE_FORMAT(d, 'yyyy-MM-dd HH:mm:ss')"},
            )
            self.validate_all(
                "SELECT DATE_FORMAT(CAST(d AS TIMESTAMP), 'M/d/yyyy h:mm:ss a')",
                read={"databricks": "SELECT DATE_FORMAT(d, 'M/d/yyyy h:mm:ss a')"},
            )
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (java): FORMAT_DATE for date-only, FORMAT_TIMESTAMP for time
        self.validate_all(
            "SELECT FORMAT_DATE(d, 'yyyy-MM-dd')",
            read={"presto": "SELECT DATE_FORMAT(d, 'yyyy-MM-dd')"},
        )
        self.validate_all(
            "SELECT FORMAT_TIMESTAMP(CAST(d AS TIMESTAMP), 'y-MM-dd HH:mm:ss')",
            read={"databricks": "SELECT DATE_FORMAT(d, 'yyyy-MM-dd HH:mm:ss')"},
        )

    def test_timestamp_seconds(self):
        # Test basic TIMESTAMP_SECONDS with integer literal
        self.validate_all(
            "FROM_UNIXTIME_WITHUNIT(1230219000, 'seconds')",
            read={
                "databricks": "TIMESTAMP_SECONDS(1230219000)",
            },
        )

        # Test TIMESTAMP_SECONDS with decimal literal (fractional seconds)
        self.validate_all(
            "FROM_UNIXTIME_WITHUNIT(1230219000.123, 'seconds')",
            read={
                "databricks": "TIMESTAMP_SECONDS(1230219000.123)",
            },
        )

        # Test TIMESTAMP_SECONDS with column reference
        self.validate_all(
            "FROM_UNIXTIME_WITHUNIT(epoch_timestamp, 'seconds')",
            read={
                "databricks": "TIMESTAMP_SECONDS(epoch_timestamp)",
            },
        )

        # Test TIMESTAMP_SECONDS with expression
        self.validate_all(
            "FROM_UNIXTIME_WITHUNIT(unix_time + 3600, 'seconds')",
            read={
                "databricks": "TIMESTAMP_SECONDS(unix_time + 3600)",
            },
        )

        # Test TIMESTAMP_SECONDS with NULL
        self.validate_all(
            "FROM_UNIXTIME_WITHUNIT(NULL, 'seconds')",
            read={
                "databricks": "TIMESTAMP_SECONDS(NULL)",
            },
        )

        # Test TIMESTAMP_SECONDS in SELECT statement
        self.validate_all(
            "SELECT FROM_UNIXTIME_WITHUNIT(1230219000, 'seconds') AS converted_timestamp",
            read={
                "databricks": "SELECT TIMESTAMP_SECONDS(1230219000) AS converted_timestamp",
            },
        )

        # Test TIMESTAMP_SECONDS in WHERE clause
        self.validate_all(
            "SELECT * FROM events WHERE created_at > FROM_UNIXTIME_WITHUNIT(1230219000, 'seconds')",
            read={
                "databricks": "SELECT * FROM events WHERE created_at > TIMESTAMP_SECONDS(1230219000)",
            },
        )

        # Test multiple TIMESTAMP_SECONDS calls
        self.validate_all(
            "SELECT FROM_UNIXTIME_WITHUNIT(start_time, 'seconds') AS start_ts, FROM_UNIXTIME_WITHUNIT(end_time, 'seconds') AS end_ts FROM events",
            read={
                "databricks": "SELECT TIMESTAMP_SECONDS(start_time) AS start_ts, TIMESTAMP_SECONDS(end_time) AS end_ts FROM events",
            },
        )

        # Test TIMESTAMP_SECONDS with CAST
        self.validate_all(
            "FROM_UNIXTIME_WITHUNIT(CAST(epoch_string AS BIGINT), 'seconds')",
            read={
                "databricks": "TIMESTAMP_SECONDS(CAST(epoch_string AS BIGINT))",
            },
        )

        # Test TIMESTAMP_SECONDS with subquery
        self.validate_all(
            "SELECT FROM_UNIXTIME_WITHUNIT((SELECT MAX(epoch_time) FROM historical_data), 'seconds') AS max_timestamp",
            read={
                "databricks": "SELECT TIMESTAMP_SECONDS((SELECT MAX(epoch_time) FROM historical_data)) AS max_timestamp",
            },
        )

    def test_timestamp_epoch(self):
        # Test timestamp 'epoch' literal
        self.validate_all(
            "CAST('1970-01-01T00:00:00.000' AS TIMESTAMP)",
            read={
                "databricks": "timestamp 'epoch'",
            },
        )

        # Test CAST('epoch' AS TIMESTAMP)
        self.validate_all(
            "CAST('1970-01-01T00:00:00.000' AS TIMESTAMP)",
            read={
                "databricks": "CAST('epoch' AS TIMESTAMP)",
            },
        )

    def test_array_agg(self):
        self.validate_all(
            "SELECT ARRAY_AGG(DISTINCT col) AS result FROM (VALUES (1), (2), (NULL), (1)) AS tab(col)",
            read={
                "databricks": "SELECT collect_list(DISTINCT col) AS result FROM VALUES (1), (2), (NULL), (1) AS tab(col)",
            },
            write={
                "databricks": "SELECT COLLECT_LIST(DISTINCT col) AS result FROM VALUES (1), (2), (NULL), (1) AS tab(col)"
            },
        )

        self.validate_all(
            "SELECT ARRAY_AGG(employee) FILTER(WHERE performance_rating > 3) OVER (PARTITION BY dept) AS top_performers FROM (VALUES ('Sales', 'Alice', 5), ('Sales', 'Bob', 2)) AS tab(dept, employee, performance_rating)",
            read={
                "databricks": "SELECT collect_list(employee) FILTER (WHERE performance_rating > 3) OVER (PARTITION BY dept) AS top_performers FROM (VALUES ('Sales', 'Alice', 5), ('Sales', 'Bob', 2)) AS tab(dept, employee, performance_rating)",
            },
            write={
                "databricks": "SELECT COLLECT_LIST(employee) FILTER(WHERE performance_rating > 3) OVER (PARTITION BY dept) AS top_performers FROM VALUES ('Sales', 'Alice', 5), ('Sales', 'Bob', 2) AS tab(dept, employee, performance_rating)",
            },
        )

        self.validate_all(
            "SELECT ARRAY_AGG(DISTINCT col) FROM (VALUES (1), (2), (NULL), (1)) AS tab(col)",
            read={
                "databricks": "SELECT collect_set(col) FROM VALUES (1), (2), (NULL), (1) AS tab(col)",
            },
        )

        self.validate_all(
            "SELECT ARRAY_AGG(DISTINCT col1) FROM (SELECT '1' AS col1 UNION ALL SELECT '1' AS col1 UNION ALL SELECT '2' AS col1 UNION ALL SELECT '2' AS col1 UNION ALL SELECT '3' AS col1)",
            read={
                "databricks": 'select collect_set(col1) from (select "1" as col1 union all select "1" as col1 union all select "2" as col1 union all select "2" as col1 union all select "3" as col1)',
            },
        )

    def test_bitwise(self):
        self.validate_all(
            "BITWISE_NOT(1)",
            read={
                "snowflake": "BITNOT(1)",
            },
        )

        self.validate_all(
            "SHIFTLEFT(x, 1)",
            read={
                "trino": "bitwise_left_shift(x, 1)",
                "duckdb": "x << 1",
                "hive": "x << 1",
                "spark": "SHIFTLEFT(x, 1)",
                "databricks": "SHIFTLEFT(x, 1)",
                "snowflake": "BITSHIFTLEFT(x, 1)",
            },
            write={
                "snowflake": "BITSHIFTLEFT(x, 1)",
                "spark": "SHIFTLEFT(x, 1)",
                "databricks": "SHIFTLEFT(x, 1)",
                "trino": "BITWISE_ARITHMETIC_SHIFT_LEFT(x, 1)",
            },
        )

        self.validate_all(
            "SELECT CASE WHEN SHIFTLEFT(1, 4) > 10 THEN SHIFTRIGHT(128, 3) ELSE SHIFTLEFT(2, 2) END AS result",
            read={
                "databricks": "SELECT CASE WHEN SHIFTLEFT(1, 4) > 10 THEN SHIFTRIGHT(128, 3) ELSE SHIFTLEFT(2, 2) END AS result",
            },
        )

        self.validate_all(
            "SHIFTRIGHT(x, 1)",
            read={
                "trino": "bitwise_right_shift(x, 1)",
                "duckdb": "x >> 1",
                "hive": "x >> 1",
                "spark": "SHIFTRIGHT(x, 1)",
                "databricks": "SHIFTRIGHT(x, 1)",
                "snowflake": "BITSHIFTRIGHT(x, 1)",
            },
            write={
                "snowflake": "BITSHIFTRIGHT(x, 1)",
                "spark": "SHIFTRIGHT(x, 1)",
                "databricks": "SHIFTRIGHT(x, 1)",
                "trino": "BITWISE_ARITHMETIC_SHIFT_RIGHT(x, 1)",
            },
        )

    def test_space(self):
        # Basic integer literal
        self.validate_all(
            "REPEAT(' ', 5)",
            read={"databricks": "SPACE(5)"},
        )

        # Column reference
        self.validate_all(
            "REPEAT(' ', n)",
            read={"databricks": "SPACE(n)"},
        )

        # Complex expression
        self.validate_all(
            "REPEAT(' ', column_count + 2)",
            read={"databricks": "SPACE(column_count + 2)"},
        )

        # Zero spaces
        self.validate_all(
            "REPEAT(' ', 0)",
            read={"databricks": "SPACE(0)"},
        )

        # In SELECT with alias
        self.validate_all(
            "SELECT REPEAT(' ', 10) AS spaces",
            read={"databricks": "SELECT SPACE(10) AS spaces"},
        )

        # With CONCAT
        self.validate_all(
            "SELECT CONCAT('Hello', REPEAT(' ', 5), 'World') AS greeting",
            read={"databricks": "SELECT CONCAT('Hello', SPACE(5), 'World') AS greeting"},
        )

    def test_databricks_to_e6data_pretty(self):
        sql = "SELECT CASE WHEN SHIFTLEFT(1, 4) > 10 THEN SHIFTRIGHT(128, 3) ELSE SHIFTLEFT(2, 2) END AS result"

        expected = """SELECT
  CASE WHEN SHIFTLEFT(1, 4) > 10 THEN SHIFTRIGHT(128, 3) ELSE SHIFTLEFT(2, 2) END AS result"""

        self.validate_all(expected, read={"databricks": sql}, pretty=True)

    def test_values_in_cte(self):
        self.validate_identity(
            "WITH cte1 AS (SELECT * FROM (VALUES ('foo_val')) AS data(c1)) SELECT foo1 FROM cte1"
        )

        self.validate_all(
            """WITH map AS (SELECT * FROM (VALUES ('allure', 'Allure', 'US')) AS map(app_id, brand, market)) SELECT app_id, brand, market FROM map""",
            read={
                "databricks": """WITH map AS (VALUES ('allure', 'Allure', 'US') AS map(app_id, brand, market)) select app_id, brand, market from map"""
            },
        )

    def test_random(self):
        self.validate_all(
            "RAND()",
            write={
                "bigquery": "RAND()",
                "clickhouse": "randCanonical()",
                "databricks": "RAND()",
                "doris": "RAND()",
                "drill": "RAND()",
                "duckdb": "RANDOM()",
                "hive": "RAND()",
                "mysql": "RAND()",
                "oracle": "DBMS_RANDOM.VALUE()",
                "postgres": "RANDOM()",
                "presto": "RAND()",
                "spark": "RAND()",
                "sqlite": "RANDOM()",
                "tsql": "RAND()",
            },
            read={
                "bigquery": "RAND()",
                "clickhouse": "randCanonical()",
                "databricks": "RAND()",
                "doris": "RAND()",
                "drill": "RAND()",
                "duckdb": "RANDOM()",
                "hive": "RAND()",
                "mysql": "RAND()",
                "oracle": "DBMS_RANDOM.VALUE()",
                "postgres": "RANDOM()",
                "presto": "RAND()",
                "spark": "RAND()",
                "sqlite": "RANDOM()",
                "tsql": "RAND()",
            },
        )

    def test_group_by_all(self):
        # Basic GROUP BY ALL test
        self.validate_all(
            "SELECT category, brand, AVG(price) AS average_price FROM products GROUP BY ALL",
            read={
                "databricks": "SELECT category, brand, AVG(price) AS average_price FROM products GROUP BY ALL"
            },
        )

        # GROUP BY ALL with CTE
        self.validate_all(
            """WITH products AS (SELECT 'Electronics' AS category, 'BrandA' AS brand, 100 AS price UNION ALL SELECT 'Electronics' AS category, 'BrandA' AS brand, 150 AS price) SELECT category, brand, AVG(price) AS average_price FROM products GROUP BY ALL""",
            read={
                "databricks": """WITH products AS (SELECT 'Electronics' AS category, 'BrandA' AS brand, 100 AS price UNION ALL SELECT 'Electronics' AS category, 'BrandA' AS brand, 150 AS price) SELECT category, brand, AVG(price) AS average_price FROM products GROUP BY ALL"""
            },
        )

        # GROUP BY ALL with ORDER BY
        self.validate_all(
            "SELECT department, COUNT(*) AS employee_count FROM employees GROUP BY ALL ORDER BY employee_count DESC NULLS LAST",
            read={
                "databricks": "SELECT department, COUNT(*) AS employee_count FROM employees GROUP BY ALL ORDER BY employee_count DESC"
            },
        )

        # GROUP BY ALL with HAVING clause
        self.validate_all(
            "SELECT region, SUM(sales) AS total_sales FROM sales_data GROUP BY ALL HAVING SUM(sales) > 1000",
            read={
                "databricks": "SELECT region, SUM(sales) AS total_sales FROM sales_data GROUP BY ALL HAVING SUM(sales) > 1000"
            },
        )

        # GROUP BY ALL with multiple aggregations
        self.validate_all(
            "SELECT product_category, COUNT(*) AS item_count, AVG(price) AS avg_price, MAX(price) AS max_price FROM inventory GROUP BY ALL",
            read={
                "databricks": "SELECT product_category, COUNT(*) AS item_count, AVG(price) AS avg_price, MAX(price) AS max_price FROM inventory GROUP BY ALL"
            },
        )

    def test_keywords(self):
        self.validate_identity("""SELECT a."variant" FROM table AS a""")

    def test_odbc_datetime_literals(self):
        """Test ODBC datetime literal parsing for Databricks queries."""

        # Test basic ODBC date literal
        self.validate_all(
            "SELECT DATE('2025-05-31')",
            read={
                "databricks": "SELECT {d '2025-05-31'}",
            },
            write={
                "databricks": "SELECT DATE('2025-05-31')",
                "e6": "SELECT DATE('2025-05-31')",
                "spark": "SELECT DATE('2025-05-31')",
            },
        )

        # Test ODBC date literal in WHERE clause
        self.validate_all(
            "SELECT * FROM t WHERE d = DATE('2025-05-31')",
            read={
                "databricks": "SELECT * FROM t WHERE d = {d '2025-05-31'}",
            },
            write={
                "databricks": "SELECT * FROM t WHERE d = DATE('2025-05-31')",
                "e6": "SELECT * FROM t WHERE d = DATE('2025-05-31')",
            },
        )

        # Test ODBC date literal in IN clause (single value)
        self.validate_all(
            "SELECT * FROM t WHERE d IN (DATE('2025-05-31'))",
            read={
                "databricks": "SELECT * FROM t WHERE d IN ({d '2025-05-31'})",
            },
            write={
                "databricks": "SELECT * FROM t WHERE d IN (DATE('2025-05-31'))",
                "e6": "SELECT * FROM t WHERE d IN (DATE('2025-05-31'))",
            },
        )

        # Test ODBC date literals in IN clause (multiple values)
        self.validate_all(
            "SELECT * FROM t WHERE d IN (DATE('2025-05-31'), DATE('2025-06-01'), DATE('2025-06-02'))",
            read={
                "databricks": "SELECT * FROM t WHERE d IN ({d '2025-05-31'}, {d '2025-06-01'}, {d '2025-06-02'})",
            },
            write={
                "databricks": "SELECT * FROM t WHERE d IN (DATE('2025-05-31'), DATE('2025-06-01'), DATE('2025-06-02'))",
                "e6": "SELECT * FROM t WHERE d IN (DATE('2025-05-31'), DATE('2025-06-01'), DATE('2025-06-02'))",
            },
        )

        # Test ODBC time literal
        self.validate_all(
            "SELECT TIME('14:30:45')",
            read={
                "databricks": "SELECT {t '14:30:45'}",
            },
            write={
                "databricks": "SELECT TIME('14:30:45')",
                "e6": "SELECT TIME('14:30:45')",
            },
        )

        # Test ODBC timestamp literal
        self.validate_all(
            "SELECT TIMESTAMP('2025-05-31 14:30:45')",
            read={
                "databricks": "SELECT {ts '2025-05-31 14:30:45'}",
            },
            write={
                "databricks": "SELECT TIMESTAMP('2025-05-31 14:30:45')",
                "e6": "SELECT TIMESTAMP('2025-05-31 14:30:45')",
            },
        )

        # Test ODBC timestamp literals in IN clause
        self.validate_all(
            "SELECT * FROM t WHERE ts IN (TIMESTAMP('2025-05-31 14:30:45'), TIMESTAMP('2025-06-01 09:15:00'))",
            read={
                "databricks": "SELECT * FROM t WHERE ts IN ({ts '2025-05-31 14:30:45'}, {ts '2025-06-01 09:15:00'})",
            },
            write={
                "databricks": "SELECT * FROM t WHERE ts IN (TIMESTAMP('2025-05-31 14:30:45'), TIMESTAMP('2025-06-01 09:15:00'))",
                "e6": "SELECT * FROM t WHERE ts IN (TIMESTAMP('2025-05-31 14:30:45'), TIMESTAMP('2025-06-01 09:15:00'))",
            },
        )

        # Test complex query with many ODBC date literals (similar to the original failing query)
        self.validate_all(
            "SELECT inventory_source_name, SUM(CAST(bid AS DOUBLE)) AS C1 FROM trader_db WHERE event_time IN (DATE('2025-05-31'), DATE('2025-06-14'), DATE('2025-07-11'), DATE('2025-06-01'), DATE('2025-06-15')) GROUP BY inventory_source_name",
            read={
                "databricks": "SELECT inventory_source_name, SUM(CAST(bid AS DOUBLE)) AS C1 FROM trader_db WHERE event_time IN ({d '2025-05-31'}, {d '2025-06-14'}, {d '2025-07-11'}, {d '2025-06-01'}, {d '2025-06-15'}) GROUP BY inventory_source_name",
            },
            write={
                "e6": "SELECT inventory_source_name, SUM(CAST(bid AS DOUBLE)) AS C1 FROM trader_db WHERE event_time IN (DATE('2025-05-31'), DATE('2025-06-14'), DATE('2025-07-11'), DATE('2025-06-01'), DATE('2025-06-15')) GROUP BY inventory_source_name",
            },
        )

        # Test mixed date and time literals
        self.validate_all(
            "SELECT * FROM events WHERE event_date = DATE('2025-05-31') AND event_time = TIME('14:30:00')",
            read={
                "databricks": "SELECT * FROM events WHERE event_date = {d '2025-05-31'} AND event_time = {t '14:30:00'}",
            },
            write={
                "e6": "SELECT * FROM events WHERE event_date = DATE('2025-05-31') AND event_time = TIME('14:30:00')",
            },
        )

        # Test ODBC literals in BETWEEN clause
        self.validate_all(
            "SELECT * FROM orders WHERE order_date BETWEEN DATE('2025-01-01') AND DATE('2025-12-31')",
            read={
                "databricks": "SELECT * FROM orders WHERE order_date BETWEEN {d '2025-01-01'} AND {d '2025-12-31'}",
            },
            write={
                "e6": "SELECT * FROM orders WHERE order_date BETWEEN DATE('2025-01-01') AND DATE('2025-12-31')",
            },
        )

    def test_interval_cast_transformation(self):
        """Test interval cast transformations for ::INTERVAL casting"""

        # Test plural to singular conversion - hours to hour
        self.validate_all(
            "INTERVAL col1 HOUR",
            read={
                "databricks": "(col1 || ' hours')::INTERVAL",
            },
        )

        # Test plural to singular conversion - minutes to minute
        self.validate_all(
            "INTERVAL col1 MINUTE",
            read={
                "databricks": "((col1) || ' minutes')::INTERVAL",
            },
        )

        # Test plural to singular conversion - days to day
        self.validate_all(
            "INTERVAL (col1 + col2) DAY",
            read={
                "databricks": "((col1 + col2) || ' days')::INTERVAL",
            },
        )

        # Test plural to singular conversion - seconds to second
        self.validate_all(
            "INTERVAL (col1 * 2 + col2 / 3) SECOND",
            read={
                "databricks": "((col1 * 2 + col2 / 3) || ' seconds')::INTERVAL",
            },
        )

        # Test plural to singular conversion - weeks to week
        self.validate_all(
            "INTERVAL (ROUND(col1, 2)) WEEK",
            read={
                "databricks": "(ROUND(col1, 2) || ' weeks')::INTERVAL",
            },
        )

        # Test plural to singular conversion - months to month
        self.validate_all(
            "INTERVAL col1 MONTH",
            read={
                "databricks": "(col1 || ' months')::INTERVAL",
            },
        )

        # Test plural to singular conversion - years to year
        self.validate_all(
            "INTERVAL col1 YEAR",
            read={
                "databricks": "(col1 || ' years')::INTERVAL",
            },
        )

        # Test singular units remain singular - hour stays hour
        self.validate_all(
            "INTERVAL col1 HOUR",
            read={
                "databricks": "(col1 || ' hour')::INTERVAL",
            },
        )

        # Test singular units remain singular - day stays day
        self.validate_all(
            "INTERVAL col1 DAY",
            read={
                "databricks": "(col1 || ' day')::INTERVAL",
            },
        )

        # Test with invalid/non-standard time units (should still work)
        self.validate_all(
            "INTERVAL col1 'invalid_unit'",
            read={
                "databricks": "(col1 || ' invalid_unit')::INTERVAL",
            },
        )

        # Test multiple interval expressions with plural conversion
        self.validate_all(
            "SELECT INTERVAL col1 HOUR, INTERVAL col2 MINUTE",
            read={
                "databricks": "SELECT (col1 || ' hours')::INTERVAL, (col2 || ' minutes')::INTERVAL",
            },
        )

        # Test in WHERE clause with plural conversion
        self.validate_all(
            "SELECT * FROM events WHERE duration > INTERVAL col1 HOUR",
            read={
                "databricks": "SELECT * FROM events WHERE duration > (col1 || ' hours')::INTERVAL",
            },
        )

        # Test case insensitive plural conversion - HOURS to hour
        self.validate_all(
            "INTERVAL col1 HOUR",
            read={
                "databricks": "(col1 || ' HOURS')::INTERVAL",
            },
        )

        # Test microseconds to microsecond conversion
        self.validate_all(
            "INTERVAL col1 'microsecond'",
            read={
                "databricks": "(col1 || ' microseconds')::INTERVAL",
            },
        )

        self.validate_all(
            'SELECT ean "STRING" FROM silver_postgres_v2.thor_inbound.inbound_sku',
            read={
                "databricks": "SELECT ean STRING FROM silver_postgres_v2.thor_inbound.inbound_sku"
            },
        )

        self.validate_all(
            'SELECT ean "INT" FROM silver_postgres_v2.thor_inbound.inbound_sku',
            read={"databricks": "SELECT ean INT FROM silver_postgres_v2.thor_inbound.inbound_sku"},
        )
        self.validate_all(
            'SELECT ean "FLOAT" FROM silver_postgres_v2.thor_inbound.inbound_sku',
            read={
                "databricks": "SELECT ean FLOAT FROM silver_postgres_v2.thor_inbound.inbound_sku"
            },
        )
        self.validate_all(
            'SELECT ean "DECIMAL" FROM silver_postgres_v2.thor_inbound.inbound_sku',
            read={
                "databricks": "SELECT ean DECIMAL FROM silver_postgres_v2.thor_inbound.inbound_sku"
            },
        )

    def test_double_quotes(self):
        self.validate_all(
            "GREATEST(AVG(voluntary_cancellation_mrr.'CANCEL FROM PAID'), 0) * 0.15"
            if os.getenv("PRESERVE_DOUBLE_QUOTES_AROUND_IDENTIFIERS_DBR", "false").lower()
            == "false"
            else 'GREATEST(AVG(voluntary_cancellation_mrr."CANCEL FROM PAID"), 0) * 0.15',
            read={
                "databricks": """ GREATEST( AVG( voluntary_cancellation_mrr."CANCEL FROM PAID" ), 0 ) * 0.15 """
            },
        )
        self.validate_all(
            "INTERVAL ('time_col') HOUR"
            if os.getenv("PRESERVE_DOUBLE_QUOTES_AROUND_IDENTIFIERS_DBR", "false").lower()
            == "false"
            else 'INTERVAL "time_col" HOUR',
            read={
                "databricks": "(\"time_col\" || ' hours')::INTERVAL",
            },
        )

        # ANSI double-quoted identifiers from a Databricks source running with
        # spark.sql.doubleQuotedIdentifiers=true. With the flag on, "..." reads as an
        # identifier; otherwise as a string literal. These mirror real BI-tool queries
        # that reference double-quoted CTE aliases bare in the outer SELECT.
        preserve_dq = (
            os.getenv("PRESERVE_DOUBLE_QUOTES_AROUND_IDENTIFIERS_DBR", "false").lower() == "true"
        )
        # bare double-quoted column references in the projection
        self.validate_all(
            'SELECT "Date", "user" FROM t' if preserve_dq else "SELECT 'Date', 'user' FROM t",
            read={"databricks": 'SELECT "Date", "user" FROM t'},
        )
        # bare double-quoted reference inside COUNT(DISTINCT ...)
        self.validate_all(
            'SELECT COUNT(DISTINCT "user") AS uv FROM t'
            if preserve_dq
            else "SELECT COUNT(DISTINCT 'user') AS uv FROM t",
            read={"databricks": 'SELECT COUNT(DISTINCT "user") AS uv FROM t'},
        )
        # multi-arg COUNT(DISTINCT ...) with a bare double-quoted reference
        self.validate_all(
            'SELECT COUNT(DISTINCT url, "session") AS upv FROM t'
            if preserve_dq
            else "SELECT COUNT(DISTINCT url, 'session') AS upv FROM t",
            read={"databricks": 'SELECT COUNT(DISTINCT url, "session") AS upv FROM t'},
        )
        # double-quoted qualifier in a JOIN condition
        self.validate_all(
            'SELECT a.b FROM x JOIN y ON x.id = y."session"'
            if preserve_dq
            else "SELECT a.b FROM x JOIN y ON x.id = y.'session'",
            read={"databricks": 'SELECT a.b FROM x JOIN y ON x.id = y."session"'},
        )

    def test_dbr_double_quoted_aggregate_argument(self):
        # DBR_DOUBLE_QUOTED_IDENTIFIERS: the lone "..." argument of AVG/MAX/MIN/SUM is a column
        from unittest import mock

        from sqlglot.dialects import databricks

        def to_e6(query):
            return parse_one(query, read="databricks").sql("e6", from_dialect="databricks")

        query = (
            'SELECT c.s."h".id FROM c.s."h" JOIN (SELECT id, MAX("u") AS u FROM c.s."h" GROUP BY id)'
            ' AS agg ON agg.u = c.s."h".u'
        )
        with mock.patch.object(databricks, "DBR_DOUBLE_QUOTED_IDENTIFIERS", True):
            self.assertEqual(to_e6(query), query)
            for function in ("AVG", "MAX", "MIN", "SUM"):
                with self.subTest(function=function):
                    sql = f'SELECT {function}("x") FROM t'
                    self.assertEqual(to_e6(sql), sql)
            for sql, expected in {
                'SELECT max("x" /* c */) FROM t': 'SELECT MAX("x" /* c */) FROM t',
                'SELECT max("x") OVER (PARTITION BY a) FROM t': (
                    'SELECT MAX("x") OVER (PARTITION BY a) FROM t'
                ),
                # still strings
                "SELECT max('x') FROM t": "SELECT MAX('x') FROM t",
                'SELECT s.max("x") FROM t': "SELECT s.max('x') FROM t",
                'SELECT max(LOWER("x")) FROM t': "SELECT MAX(LOWER('x')) FROM t",
                'SELECT CONCAT("x") FROM t': "SELECT CONCAT('x') FROM t",
                'SELECT COALESCE(max, "x") FROM t': "SELECT COALESCE(max, 'x') FROM t",
                'SELECT MAX("x", "y") FROM t': "SELECT GREATEST('x', 'y') FROM t",
                'SELECT * FROM t WHERE y IN ("x")': "SELECT * FROM t WHERE y IN ('x')",
                'max("x")': 'MAX("x")',
            }.items():
                with self.subTest(sql=sql):
                    self.assertEqual(to_e6(sql), expected)

        with mock.patch.object(databricks, "DBR_DOUBLE_QUOTED_IDENTIFIERS", False):
            self.assertEqual(to_e6('SELECT MAX("x") FROM t'), "SELECT MAX('x') FROM t")

    def test_dbr_double_quoted_identifier_aliases(self):
        """DBR_DOUBLE_QUOTED_IDENTIFIERS turns on STRING_ALIASES so a double-quoted alias
        from an ANSI-quoted Databricks source (spark.sql.doubleQuotedIdentifiers=true)
        parses as an identifier instead of a string. Off by default, where an implicit
        ``expr "alias"`` is a parse error. A genuine ``"..."`` string literal in a value
        position is untouched either way, so it is never misread as a column.
        """
        import sqlglot
        from sqlglot.errors import ParseError

        if os.getenv("DBR_DOUBLE_QUOTED_IDENTIFIERS", "false").lower() == "true":
            # implicit double-quoted alias parses as an identifier
            self.validate_all(
                'SELECT c "Date" FROM t',
                read={"databricks": 'SELECT c "Date" FROM t'},
            )
        else:
            # default: an implicit string alias is a parse error
            with self.assertRaises(ParseError):
                sqlglot.transpile('SELECT c "Date" FROM t', read="databricks")

        # a genuine double-quoted string in a value position stays a string, both ways
        self.validate_all(
            "SELECT * FROM t WHERE c = 'web'",
            read={"databricks": 'SELECT * FROM t WHERE c = "web"'},
        )

    def test_postgres_jsonb_map_access(self):
        """HYBRID_MULTIDIALECT: Postgres ::jsonb on a column that is a Databricks MAP in E6
        has no E6 target, so the cast is dropped; arrow access (-> / ->>) on it is map-key
        lookup, so it becomes E6 colon syntax map:key. jsonb_typeof is left for the planner."""
        import sqlglot
        from sqlglot.dialects import e6 as e6_module

        def pg_to_e6(sql):
            return sqlglot.parse_one(sql, read="postgres").sql(
                dialect="e6", from_dialect="postgres"
            )

        original = e6_module.HYBRID_MULTIDIALECT
        e6_module.HYBRID_MULTIDIALECT = True
        try:
            # ::jsonb cast is stripped everywhere (CAST and TRY_CAST)
            self.assertEqual(pg_to_e6("SELECT x::jsonb FROM t"), "SELECT x FROM t")
            self.assertEqual(pg_to_e6("SELECT CAST(x AS JSONB) FROM t"), "SELECT x FROM t")
            self.assertEqual(pg_to_e6("SELECT TRY_CAST(x AS JSONB) FROM t"), "SELECT x FROM t")
            self.assertEqual(
                pg_to_e6("SELECT jsonb_typeof(x::jsonb) FROM t"), "SELECT JSONB_TYPEOF(x) FROM t"
            )
            # a non-JSONB cast is untouched
            self.assertEqual(pg_to_e6("SELECT x::int FROM t"), "SELECT CAST(x AS INT) FROM t")

            # arrow key access -> E6 colon syntax map:key (with/without the cast, -> and ->>)
            self.assertEqual(pg_to_e6("SELECT (x::jsonb) ->> 'k' FROM t"), "SELECT x:k FROM t")
            self.assertEqual(pg_to_e6("SELECT (x::jsonb) -> 'k' FROM t"), "SELECT x:k FROM t")
            self.assertEqual(pg_to_e6("SELECT x ->> 'k' FROM t"), "SELECT x:k FROM t")
            # chained arrows -> colon path; a reserved key is double-quoted
            self.assertEqual(pg_to_e6("SELECT x -> 'a' ->> 'b' FROM t"), "SELECT x:a:b FROM t")
            self.assertEqual(pg_to_e6("SELECT x ->> 'limit' FROM t"), 'SELECT x:"limit" FROM t')
            # a non-key arrow (integer subscript) is left as JSON_EXTRACT
            self.assertEqual(
                pg_to_e6("SELECT x -> 0 FROM t"), "SELECT JSON_EXTRACT(x, '$[0]') FROM t"
            )
            # ONLY the arrow is rewritten: the JSON_EXTRACT / json_extract_path[_text]
            # functions parse into the same node (no only_json_types) and must stay JSON_EXTRACT
            self.assertEqual(
                pg_to_e6("SELECT JSON_EXTRACT(x, '$.k') FROM t"),
                "SELECT JSON_EXTRACT(x, '$.k') FROM t",
            )
            self.assertEqual(
                pg_to_e6("SELECT json_extract_path_text(x, 'k') FROM t"),
                "SELECT JSON_EXTRACT(x, '$.k') FROM t",
            )
        finally:
            e6_module.HYBRID_MULTIDIALECT = original

        # Without the flag the Postgres path is unchanged (overrides only fire under HYBRID)
        self.assertEqual(
            pg_to_e6("SELECT (x::jsonb) ->> 'k' FROM t"),
            "SELECT JSON_EXTRACT((CAST(x AS JSONB)), '$.k') FROM t",
        )
        self.assertEqual(pg_to_e6("SELECT x::jsonb FROM t"), "SELECT CAST(x AS JSONB) FROM t")

    def test_hybrid_multidialect_databricks_function_mappings(self):
        """HYBRID_MULTIDIALECT: Databricks scalar functions that Postgres parses into a
        confident (but wrong) node -- with no Anonymous/backtick tell -- must still emit
        Databricks-correct E6 when from_dialect="postgres". These were transpiling to a
        wrong/failing E6 form (verified on the engine): DATEDIFF/DATE_DIFF (args
        reordered -> NULL), TIMESTAMPDIFF (args scrambled -> error), TO_TIMESTAMP
        (epoch conversion instead of a cast -> error).
        """
        import sqlglot
        from sqlglot.dialects import e6 as e6_module

        def pg_to_e6(sql):
            return sqlglot.parse_one(sql, read="postgres").sql(
                dialect="e6", from_dialect="postgres"
            )

        original = e6_module.HYBRID_MULTIDIALECT
        e6_module.HYBRID_MULTIDIALECT = True
        try:
            # DATEDIFF/DATE_DIFF: Databricks order (end, start, unit), not PG (unit, start, end)
            self.assertEqual(
                pg_to_e6("SELECT DATEDIFF(d_end, d_start)"),
                "SELECT DATE_DIFF(d_end, d_start, 'DAY')",
            )
            self.assertEqual(
                pg_to_e6("SELECT DATE_DIFF(d_end, d_start)"),
                "SELECT DATE_DIFF(d_end, d_start, 'DAY')",
            )
            # TIMESTAMPDIFF: Postgres reads the Databricks (unit, start, end) form, so E6 gets
            # the same unit-first TIMESTAMP_DIFF as the Databricks path
            self.assertEqual(
                pg_to_e6("SELECT TIMESTAMPDIFF(MONTH, ts_start, ts_end)"),
                "SELECT TIMESTAMP_DIFF('MONTH', ts_start, ts_end)",
            )
            # TO_TIMESTAMP is a cast in Databricks, not FROM_UNIXTIME (epoch -> ts)
            self.assertEqual(pg_to_e6("SELECT TO_TIMESTAMP(x)"), "SELECT CAST(x AS TIMESTAMP)")
        finally:
            e6_module.HYBRID_MULTIDIALECT = original

        # Without the flag the Postgres path is unchanged (overrides only fire under HYBRID)
        self.assertEqual(pg_to_e6("SELECT TO_TIMESTAMP(x)"), "SELECT FROM_UNIXTIME(x)")
        self.assertEqual(
            pg_to_e6("SELECT DATEDIFF(d_end, d_start)"),
            "SELECT DATE_DIFF('DAY', d_start, d_end)",
        )

        # The Databricks path now emits E6's documented unit-first DATE_DIFF(unit, start, end).
        def dbr_to_e6(sql):
            return sqlglot.parse_one(sql, read="databricks").sql(
                dialect="e6", from_dialect="databricks"
            )

        self.assertEqual(
            dbr_to_e6("SELECT DATEDIFF(d_end, d_start)"),
            "SELECT DATE_DIFF('DAY', d_start, d_end)",
        )
        self.assertEqual(
            dbr_to_e6("SELECT TIMESTAMPDIFF(MONTH, ts_start, ts_end)"),
            "SELECT TIMESTAMP_DIFF('MONTH', ts_start, ts_end)",
        )
        self.assertEqual(dbr_to_e6("SELECT TO_TIMESTAMP(x)"), "SELECT CAST(x AS TIMESTAMP)")

    def test_dbr_default_string_escapes(self):
        """Databricks default string literals drop the backslash before an otherwise-
        unrecognized character (\\<other> -> <other>), e.g. '\\"' -> ". The known sequences
        (\\n \\t ...) become control chars and \\% / \\_ keep the slash (LIKE). Previously
        sqlglot kept the backslash (legacy spark.sql.parser.escapedStringLiterals=true) and
        the E6 generator re-escaped it to \\\\, doubling it. The fix is in the Python
        tokenizer, so the test forces it -- the Rust tokenizer does not honor it yet.
        """
        from unittest import mock

        import sqlglot
        from sqlglot import tokens as tok

        def to_e6(sql):
            return sqlglot.transpile(sql, read="databricks", write="e6", from_dialect="databricks")[
                0
            ]

        with mock.patch.object(tok, "USE_RS_TOKENIZER", False):
            # \<other> drops the slash (no doubling)
            self.assertEqual(to_e6(r"""SELECT '\"x\"'"""), "SELECT '\"x\"'")
            # \% and \_ keep the backslash (LIKE patterns)
            self.assertEqual(to_e6(r"SELECT '\%a'"), r"SELECT '\\%a'")
            self.assertEqual(to_e6(r"SELECT '\_a'"), r"SELECT '\\_a'")
            # a literal backslash and an escaped quote are preserved
            self.assertEqual(to_e6(r"SELECT '\\a'"), r"SELECT '\\a'")
            self.assertEqual(to_e6(r"SELECT 'O\'Connell'"), r"SELECT 'O\'Connell'")

    def test_databricks_passthrough_functions(self):
        """ARRAY_DISTINCT, STACK and FORMAT_STRING are valid Databricks functions sqlglot has no
        dedicated node for. They are typed only in the Databricks parser (databricks.py), so they
        stay exp.Anonymous under Postgres -- the tell the hybrid multidialect path uses to reparse
        a subquery as Databricks -- while becoming typed nodes in that reparse (which stops the
        guard rejecting them as "unknown to both dialects"). E6 preserves the Databricks spelling.
        """
        import sqlglot
        from sqlglot import exp

        # Databricks -> E6: pass through unchanged
        self.validate_all(
            "SELECT ARRAY_DISTINCT(a)", read={"databricks": "SELECT array_distinct(a)"}
        )
        self.validate_all(
            "SELECT STACK(2, 'a', x, 'b', y)",
            read={"databricks": "SELECT stack(2, 'a', x, 'b', y)"},
        )
        self.validate_all(
            "SELECT FORMAT_STRING('%s-%d', a, b)",
            read={"databricks": "SELECT format_string('%s-%d', a, b)"},
        )

        # Typed under Databricks, but Anonymous under Postgres (so the reparse still fires).
        for sql in (
            "SELECT array_distinct(a)",
            "SELECT stack(2, 'a', x, 'b', y)",
            "SELECT format_string('%s-%d', a, b)",
        ):
            self.assertIsNone(sqlglot.parse_one(sql, read="databricks").find(exp.Anonymous))
            self.assertIsNotNone(sqlglot.parse_one(sql, read="postgres").find(exp.Anonymous))

    def test_hybrid_multidialect_passthrough_functions(self):
        """HYBRID_MULTIDIALECT end-to-end: a Postgres outer wrapper around a Databricks subquery
        using ARRAY_DISTINCT / STACK / FORMAT_STRING. Each function is Anonymous under Postgres, so
        the subquery is reparsed as Databricks; it must transpile (not raise the "unknown to both
        dialects" ValueError) and preserve the Databricks spelling.
        """
        import os
        import sqlglot
        from sqlglot.dialects import e6 as e6_module
        from sqlglot.dialects import databricks as dbr_module

        def pg_to_e6(sql):
            return sqlglot.parse_one(sql, read="postgres").sql(
                dialect="e6", from_dialect="postgres"
            )

        orig_hybrid = e6_module.HYBRID_MULTIDIALECT
        orig_dbr = dbr_module.DBR_DOUBLE_QUOTED_IDENTIFIERS
        e6_module.HYBRID_MULTIDIALECT = True
        dbr_module.DBR_DOUBLE_QUOTED_IDENTIFIERS = True
        try:
            self.assertEqual(
                pg_to_e6('SELECT "s".a FROM (SELECT array_distinct(x) AS a FROM t) "s"'),
                'SELECT "s".a FROM (SELECT ARRAY_DISTINCT(x) AS a FROM t) AS "s"',
            )
            self.assertEqual(
                pg_to_e6(
                    'SELECT "s".m FROM (SELECT m, v FROM t '
                    "LATERAL VIEW stack(2, 'a', c1, 'b', c2) lv AS m, v) \"s\""
                ),
                'SELECT "s".m FROM (SELECT m, v FROM t '
                "LATERAL VIEW STACK(2, 'a', c1, 'b', c2) lv AS m, v) AS \"s\"",
            )
            self.assertEqual(
                pg_to_e6(
                    'SELECT "s".a FROM (SELECT format_string(\'%s-%d\', n, i) AS a FROM t) "s"'
                ),
                'SELECT "s".a FROM (SELECT FORMAT_STRING(\'%s-%d\', n, i) AS a FROM t) AS "s"',
            )

            # Regression: the real customer queries (masked) that failed the hybrid guard with
            # "function unknown to both Postgres and Databricks" -- Q487693-170 (ARRAY_DISTINCT)
            # and Q487693-139 (STACK). They must now transpile and keep the function. Fixtures
            # store the post-rewrite form (backticks -> double quotes, as HYBRID does up front).
            fixtures = os.path.join(os.path.dirname(__file__), "..", "fixtures")
            with open(os.path.join(fixtures, "e6_hybrid_array_distinct.sql")) as f:
                self.assertIn("ARRAY_DISTINCT(", pg_to_e6(f.read().strip()))
            with open(os.path.join(fixtures, "e6_hybrid_stack.sql")) as f:
                self.assertIn("STACK(", pg_to_e6(f.read().strip()))
        finally:
            e6_module.HYBRID_MULTIDIALECT = orig_hybrid
            dbr_module.DBR_DOUBLE_QUOTED_IDENTIFIERS = orig_dbr

    def test_hybrid_multidialect_join_condition_tell(self):
        """HYBRID_MULTIDIALECT: a Databricks tell (an Anonymous, e.g. TIMESTAMPADD) in a join's
        ON is reparsed as Databricks in place (join_sql), and the FROM-base subquery that ON
        links to is reparsed as Databricks too (subquery_sql via the adjacent join condition).
        The outer Postgres wrapper must NOT over-capture -- its implicit-alias projections stay
        aliases (they would otherwise collapse to CONCAT once reparsed as Databricks).

        ``arr[1]`` renders ELEMENT_AT(arr, 2) on both paths (a postgres-read subscript is the
        Databricks 0-based one too); the join's TIMESTAMP_ADD and the implicit aliases show
        which regions were reparsed as Databricks.
        """
        import sqlglot
        from sqlglot.dialects import e6 as e6_module
        from sqlglot.dialects import databricks as dbr_module

        def pg_to_e6(sql):
            return sqlglot.parse_one(sql, read="postgres").sql(
                dialect="e6", from_dialect="postgres"
            )

        orig_hybrid = e6_module.HYBRID_MULTIDIALECT
        orig_dbr = dbr_module.DBR_DOUBLE_QUOTED_IDENTIFIERS
        e6_module.HYBRID_MULTIDIALECT = True
        dbr_module.DBR_DOUBLE_QUOTED_IDENTIFIERS = True
        try:
            # A join ON tell reparses the join in place (TIMESTAMP_ADD), and the adjacent FROM-base
            # subquery it links to is reparsed as Databricks too (arr[1] -> ELEMENT_AT(arr, 2)).
            self.assertEqual(
                pg_to_e6(
                    'SELECT "s".x "x" FROM (SELECT arr[1] AS x, k, ts FROM t) AS "s" '
                    'LEFT JOIN dim AS "b" ON "s".k = "b".k '
                    'AND timestampadd(MICROSECOND, -1, "s".ts) >= "b".eff'
                ),
                'SELECT "s".x AS "x" FROM (SELECT ELEMENT_AT(arr, 2) AS x, k, ts FROM t) AS "s" '
                'LEFT JOIN dim AS "b" ON "s".k = "b".k '
                'AND TIMESTAMP_ADD(\'MICROSECOND\', -1, "s".ts) >= "b".eff',
            )

            # No tell in the join ON -> older behavior: the subquery stays on the postgres path
            # and the join is unchanged.
            self.assertEqual(
                pg_to_e6(
                    'SELECT "s".x "x" FROM (SELECT arr[1] AS x, k FROM t) AS "s" '
                    'LEFT JOIN dim AS "b" ON "s".k = "b".k'
                ),
                'SELECT "s".x AS "x" FROM (SELECT ELEMENT_AT(arr, 2) AS x, k FROM t) AS "s" '
                'LEFT JOIN dim AS "b" ON "s".k = "b".k',
            )

            # Over-capture guard: the tell is in a nested join, so only that join and the inner
            # subquery "c" it links to reparse as Databricks (TIMESTAMP_ADD, ELEMENT_AT(arr, 2)).
            # The outer wrapper "o" does NOT reparse -- its implicit-alias projections stay
            # aliases (no CONCAT) and arr[1] is shifted once, not twice.
            self.assertEqual(
                pg_to_e6(
                    'SELECT "o".a "a" FROM (SELECT "c".k "a", "c".z "b" '
                    'FROM (SELECT k, arr[1] z, ts FROM t) AS "c" '
                    'LEFT JOIN dim AS "d" ON "c".k = "d".k '
                    'AND timestampadd(MICROSECOND, -1, "c".ts) >= "d".eff) AS "o"'
                ),
                'SELECT "o".a AS "a" FROM (SELECT "c".k AS "a", "c".z AS "b" '
                'FROM (SELECT k, ELEMENT_AT(arr, 2) AS z, ts FROM t) AS "c" '
                'LEFT JOIN dim AS "d" ON "c".k = "d".k '
                'AND TIMESTAMP_ADD(\'MICROSECOND\', -1, "c".ts) >= "d".eff) AS "o"',
            )
        finally:
            e6_module.HYBRID_MULTIDIALECT = orig_hybrid
            dbr_module.DBR_DOUBLE_QUOTED_IDENTIFIERS = orig_dbr

    def test_powerbi_mixed_quote_sf_to_dbr(self):
        """Power BI SF->DBR->E6 path for mixed-quote queries.

        Power BI Snowflake SQL mixes ANSI double-quoted identifiers (outer
        wrapper) with Databricks backtick identifiers (inner CTEs). Parsing as
        SnowflakeBackticks (which accepts both " and ` as identifiers) keeps
        every identifier an identifier and every single-quoted string a literal,
        then the existing Databricks->E6 step renders them as E6 identifiers.
        """
        import sqlglot
        from sqlglot.dialects.snowflake_backticks import SnowflakeBackticks

        def sf_backtick_to_e6(sql):
            dbr = sqlglot.transpile(
                sql, read=SnowflakeBackticks, write="databricks", identify=False
            )[0]
            return sqlglot.transpile(dbr, read="databricks", write="e6")[0]

        # Mixed: backtick-quoted table + ANSI double-quoted identifiers +
        # single-quoted literal. Identifiers stay identifiers; 'lit' stays a literal.
        self.assertEqual(
            sf_backtick_to_e6(
                'SELECT "ID" AS "c47", "k" FROM cat.`MyTbl` WHERE "k" = \'lit\' GROUP BY "ID"'
            ),
            'SELECT "ID" AS "c47", "k" FROM cat."MyTbl" WHERE "k" = \'lit\' GROUP BY "ID"',
        )

        # Standalone double-quoted identifier in projection and GROUP BY must NOT
        # become the string literal 'ID'.
        self.assertEqual(
            sf_backtick_to_e6('SELECT "ID" FROM cat.`Tbl` GROUP BY "ID"'),
            'SELECT "ID" FROM cat."Tbl" GROUP BY "ID"',
        )

        # Single-quoted string stays a literal.
        self.assertEqual(
            sf_backtick_to_e6("SELECT 'hello' AS x FROM t"),
            "SELECT 'hello' AS x FROM t",
        )

        # Regression: base Snowflake (no backtick variant) already treats "ID" as
        # an identifier, so default behavior is unchanged.
        self.assertEqual(
            sqlglot.transpile('SELECT "ID" FROM t', read="snowflake", write="e6")[0],
            'SELECT "ID" FROM t',
        )

    def test_multidialect_split_per_region(self):
        """Multi-dialect (BI-tool) transpile: a Postgres outer wrapper around inner
        Databricks subqueries. Each subquery that FAILS the Postgres parse is transpiled
        Databricks -> e6; the rest is transpiled Postgres -> e6; then the pieces are
        spliced. No merge into Databricks first.

        Outer ``"id"`` identifiers stay identifiers; inner Databricks ``"str"`` string
        literals become ``'str'``; inner backtick identifiers become ``"id"``.
        """
        import sqlglot
        from apis.utils.multidialect import split_pg_outer, split_custom_sql_alias, _splice

        def _region(sql, dialect):
            return sqlglot.parse_one(sql, read=dialect, error_level=None).sql(
                dialect="e6", from_dialect=dialect
            )

        def _pieces_to_e6(outer, inner):
            out = _region(outer, "postgres")
            for marker, subquery in inner.items():
                out = _splice(out, marker, _region(subquery, "databricks"))
            return out

        def pg_to_e6(sql):
            return _pieces_to_e6(*split_pg_outer(sql))

        def alias_to_e6(sql):  # the SAMSUNG_TABLEAU_DASHBOARD path
            return _pieces_to_e6(*split_custom_sql_alias(sql))

        # FROM-derived inner subquery: backtick identifiers -> "..." ; outer "a" kept.
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM (SELECT `x` FROM `t`) "s"'),
            'SELECT "a" FROM (SELECT "x" FROM "t") AS "s"',
        )

        # The core conflict: inner Databricks "active"/"Y"/"N" string literals -> '...'
        # while the outer "flag" identifier stays an identifier.
        self.assertEqual(
            pg_to_e6(
                'SELECT "flag" FROM '
                '(SELECT CASE WHEN `s` = "active" THEN "Y" ELSE "N" END AS flag FROM `t`) "q"'
            ),
            'SELECT "flag" FROM '
            "(SELECT CASE WHEN \"s\" = 'active' THEN 'Y' ELSE 'N' END AS flag FROM \"t\") AS \"q\"",
        )

        # IN-subquery context.
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM t WHERE "a" IN (SELECT `x` FROM `t`)'),
            'SELECT "a" FROM t WHERE "a" IN (SELECT "x" FROM "t")',
        )

        # A backtick inside a function call must not be mistaken for a subquery.
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM (SELECT CONCAT(`x`, \'y\') AS c FROM `t`) "s"'),
            'SELECT "a" FROM (SELECT CONCAT("x", \'y\') AS c FROM "t") AS "s"',
        )

        # Multiple inner subqueries are pulled out one error at a time.
        self.assertEqual(
            pg_to_e6(
                'SELECT "a" FROM (SELECT `x` FROM `t1`) "p" '
                'JOIN (SELECT `y` FROM `t2`) "q" ON "p"."x" = "q"."y"'
            ),
            'SELECT "a" FROM (SELECT "x" FROM "t1") AS "p" '
            'JOIN (SELECT "y" FROM "t2") AS "q" ON "p"."x" = "q"."y"',
        )

        # A numeric TRUNC in the OUTER stays Postgres (no "date truncation needs a unit"
        # crash) — the reason we don't merge into Databricks first.
        self.assertEqual(
            pg_to_e6('SELECT TRUNC("x") AS n FROM (SELECT `x` FROM `t`) "q"'),
            'SELECT "x" AS n FROM (SELECT "x" FROM "t") AS "q"',
        )

        # An inner Databricks SPLIT stays a plain SPLIT (no \\Q..\\E regex-quoting that a
        # Postgres literal-split would add and that e6 can't evaluate).
        self.assertEqual(
            pg_to_e6("SELECT arr FROM (SELECT split('1,2', ',') AS arr FROM `t`) \"q\""),
            "SELECT arr FROM (SELECT SPLIT('1,2', ',') AS arr FROM \"t\") AS \"q\"",
        )

        # Digit-leading map keys (e.g. `additional_properties_json.1st_priority...`) are invalid
        # Postgres ("trailing junk after numeric literal"), so the inner subquery fails the
        # Postgres parse and is pulled out as a Databricks region -- where it lexes as a quoted
        # dot-member, not silently corrupted into `.1 AS st_col` by the Postgres number rule.
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM (SELECT x.1st_col FROM t x) "s"'),
            'SELECT "a" FROM (SELECT x."1st_col" FROM t AS x) AS "s"',
        )
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM (SELECT x.1st_col, x.2nd_col FROM t x) "s"'),
            'SELECT "a" FROM (SELECT x."1st_col", x."2nd_col" FROM t AS x) AS "s"',
        )

        # No inner subquery to hold out -> the whole query is transpiled as Postgres.
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM tbl WHERE "a" = 1'),
            'SELECT "a" FROM tbl WHERE "a" = 1',
        )

        # A nested scalar subquery inside an inner subquery's projection: the whole inner
        # subquery is pulled out as ONE region (never the scalar separately), so no
        # placeholder marker can leak into the output.
        self.assertEqual(
            pg_to_e6('SELECT "a" FROM (SELECT `x`, (SELECT `y` FROM `u`) AS sub FROM `t`) "s"'),
            'SELECT "a" FROM (SELECT "x", (SELECT "y" FROM "u") AS sub FROM "t") AS "s"',
        )

        # Many sibling inner subqueries are all pulled in a single tokenize pass.
        self.assertEqual(
            pg_to_e6(
                'SELECT * FROM (SELECT `c0` FROM `t0`) "s0", '
                '(SELECT `c1` FROM `t1`) "s1", (SELECT `c2` FROM `t2`) "s2"'
            ),
            'SELECT * FROM (SELECT "c0" FROM "t0") AS "s0", '
            '(SELECT "c1" FROM "t1") AS "s1", (SELECT "c2" FROM "t2") AS "s2"',
        )

        # SAMSUNG_TABLEAU_DASHBOARD path (split_custom_sql_alias): a no-backtick native subquery
        # is invisible to the backtick scan and parses cleanly as Postgres; its "Custom SQL Query"
        # alias is what pulls it onto the Databricks path, so its SPLIT stays literal (no \\Q..\\E
        # a Postgres split would add).
        self.assertEqual(
            alias_to_e6(
                "SELECT \"a\" FROM (SELECT split('1,2', ',') AS arr FROM dlt.s.t) \"Custom SQL Query\""
            ),
            "SELECT \"a\" FROM (SELECT SPLIT('1,2', ',') AS arr FROM dlt.s.t) AS \"Custom SQL Query\"",
        )

        # Same, with an explicit AS before the alias.
        self.assertEqual(
            alias_to_e6(
                "SELECT \"a\" FROM (SELECT split('1,2', ',') AS arr FROM dlt.s.t) AS \"Custom SQL Query\""
            ),
            "SELECT \"a\" FROM (SELECT SPLIT('1,2', ',') AS arr FROM dlt.s.t) AS \"Custom SQL Query\"",
        )

        # "Custom SQL Query" also appears as a projection qualifier ("Custom SQL Query"."arr");
        # only the table-alias occurrence is pulled, never the "."-qualified reference.
        self.assertEqual(
            alias_to_e6(
                'SELECT "Custom SQL Query"."arr" FROM (SELECT split(\'1,2\', \',\') AS arr FROM dlt.s.t) "Custom SQL Query"'
            ),
            'SELECT "Custom SQL Query"."arr" FROM (SELECT SPLIT(\'1,2\', \',\') AS arr FROM dlt.s.t) AS "Custom SQL Query"',
        )

    def test_samsung_tableau_escape_strings(self):
        """(SAMSUNG_TABLEAU_DASHBOARD, SUBQUERY_TREE or SUBQUERY_TREE_MULTIDIALECT) +
        STRIP_E_STRING_PREFIX: Databricks reads a Postgres escape string E'...' (e.g. a Tableau
        parameter bound by its Postgres connector) as a plain string. The flag is read at
        import, so the flagged cases run in a subprocess."""
        import json
        import subprocess
        import sys

        from sqlglot.errors import ParseError

        with self.assertRaises(ParseError):
            parse_one("SELECT E'x'", read="databricks")

        cases = {
            # each escape Tableau's Extended string format writes
            r"SELECT E'a\nb'": r"SELECT 'a\nb'",
            r"SELECT E'a\rb'": r"SELECT 'a\rb'",
            r"SELECT E'a\tb'": r"SELECT 'a\tb'",
            r"SELECT E'a\bb'": r"SELECT 'a\bb'",
            r"SELECT E'a\fb'": r"SELECT 'a\fb'",
            r"SELECT E'C:\\tmp'": r"SELECT 'C:\\tmp'",
            r"SELECT E'it\'s'": r"SELECT 'it\'s'",
            r"SELECT e'x\n'": r"SELECT 'x\n'",
            "SELECT E'한국\\n'": "SELECT '한국\\n'",
            r"SELECT split(E'a,b\n', ',')": r"SELECT SPLIT('a,b\n', ',')",
            # an E right before a quote that is not an escape string is unchanged
            "SELECT e.x FROM t e WHERE e.x='y'": "SELECT e.x FROM t AS e WHERE e.x = 'y'",
            "SELECT CASE WHEN a THEN 'x' ELSE'y' END": "SELECT CASE WHEN a THEN 'x' ELSE 'y' END",
            "SELECT * FROM t WHERE name LIKE'%e'": "SELECT * FROM t WHERE name LIKE '%e'",
            "SELECT date'2020-01-01'": "SELECT CAST('2020-01-01' AS DATE)",
        }
        code = (
            "import json, sys, sqlglot; "
            "print(json.dumps([sqlglot.transpile(q, read='databricks', write='e6')[0] "
            "for q in json.loads(sys.argv[1])]))"
        )

        def run(**flags):
            return subprocess.run(
                [sys.executable, "-c", code, json.dumps(list(cases))],
                capture_output=True,
                text=True,
                env={**os.environ, **flags},
            )

        gates = ("SAMSUNG_TABLEAU_DASHBOARD", "SUBQUERY_TREE", "SUBQUERY_TREE_MULTIDIALECT")
        for flag in (*gates, "STRIP_E_STRING_PREFIX"):
            with self.subTest(only=flag):
                self.assertIn("ParseError", run(**{flag: "true"}).stderr)

        for gate in gates:
            result = run(**{gate: "true", "STRIP_E_STRING_PREFIX": "true"})
            self.assertEqual(result.stderr.count("Error"), 0, result.stderr)
            for (sql, expected), actual in zip(cases.items(), json.loads(result.stdout)):
                with self.subTest(gate=gate, sql=sql):
                    self.assertEqual(actual, expected)

    def test_samsung_tableau_end_to_end(self):
        """A Samsung Tableau query (Postgres wrapper around the Databricks "Custom SQL Query")
        whose parameter arrived as E'...\n', through the SAMSUNG_TABLEAU_DASHBOARD split, under
        each sub-flag. The E' flag is read at import, so each case runs in a subprocess."""
        import subprocess
        import sys

        query = (
            'SELECT "Custom SQL Query"."du_id" AS "du_id" FROM (SELECT * FROM `dlt`.`w`.`t` '
            "WHERE (E'VZ_1,VZ_2\\n' = 'All' OR GNODEB_ID IN (SELECT trim(v) AS GNODEB_ID "
            "FROM (SELECT explode(split(E'VZ_1,VZ_2\\n', ',')) AS v) g))) \"Custom SQL Query\""
        )
        code = (
            "import sys, sqlglot\n"
            "from apis.utils.multidialect import _splice, split_custom_sql_alias\n"
            "outer, inner = split_custom_sql_alias(sys.argv[1])\n"
            "out = sqlglot.parse_one(outer, read='postgres').sql("
            "dialect='e6', from_dialect='postgres')\n"
            "for marker, sql in inner.items():\n"
            "    e6 = sqlglot.parse_one(sql, read='databricks').sql("
            "dialect='e6', from_dialect='databricks')\n"
            "    out = _splice(out, marker, e6)\n"
            "print(out)\n"
        )

        def run(**flags):
            env = {**os.environ, "SAMSUNG_TABLEAU_DASHBOARD": "true", **flags}
            return subprocess.run(
                [sys.executable, "-c", code, query], capture_output=True, text=True, env=env
            )

        expected = (
            'SELECT "Custom SQL Query"."du_id" AS "du_id" FROM (SELECT * FROM "dlt"."w"."t" '
            "WHERE ('VZ_1,VZ_2{nl}' = 'All' OR GNODEB_ID IN (SELECT TRIM(v) AS GNODEB_ID "
            "FROM (SELECT EXPLODE(SPLIT('VZ_1,VZ_2{nl}', ',')) AS v) AS g))) AS \"Custom SQL Query\""
        )

        # (importing apis prints a storage-client banner first, so compare the last stdout line)
        # Samsung flag alone: unchanged from before, Databricks rejects E'...'
        self.assertIn("ParseError", run().stderr)
        # + STRIP_E_STRING_PREFIX: parses, the newline is kept
        result = run(STRIP_E_STRING_PREFIX="true")
        self.assertEqual(result.stdout.splitlines()[-1], expected.format(nl="\\n"), result.stderr)
        # + STRIP_STRING_NEWLINES as well: the newline is dropped from the value
        result = run(STRIP_E_STRING_PREFIX="true", STRIP_STRING_NEWLINES="true")
        self.assertEqual(result.stdout.splitlines()[-1], expected.format(nl=""), result.stderr)

    def test_strip_string_newlines(self):
        """(SAMSUNG_TABLEAU_DASHBOARD, SUBQUERY_TREE or SUBQUERY_TREE_MULTIDIALECT) +
        STRIP_STRING_NEWLINES: every string literal loses its line feeds. Either flag alone
        leaves strings unchanged."""
        from unittest import mock

        gates = ("SAMSUNG_TABLEAU_DASHBOARD", "SUBQUERY_TREE", "SUBQUERY_TREE_MULTIDIALECT")
        for flag in (*gates, "STRIP_STRING_NEWLINES"):
            with self.subTest(only=flag), mock.patch.dict(os.environ, {flag: "true"}):
                self.validate_identity(r"SELECT 'a\nb'")

        for gate in gates:
            with (
                self.subTest(gate=gate),
                mock.patch.dict(os.environ, {gate: "true", "STRIP_STRING_NEWLINES": "true"}),
            ):
                self.validate_all(r"SELECT 'ab'", read={"databricks": r"SELECT 'a\nb'"})
                self.validate_all("SELECT 'ab'", read={"postgres": "SELECT 'a\nb'"})
                self.validate_all(
                    "SELECT CONCAT(a, '', b), 'x\\ty', 1",
                    read={"databricks": r"SELECT concat(a, '\n', b), 'x\ty', 1"},
                )

    def test_postgres_tableau_escape_strings(self):
        """(SAMSUNG_TABLEAU_DASHBOARD, SUBQUERY_TREE or SUBQUERY_TREE_MULTIDIALECT) +
        STRIP_E_STRING_PREFIX: Postgres reads a Tableau E'...' parameter as a plain string with
        its backslash escapes decoded, as Databricks does. The flag is read at import, so the
        cases run in a subprocess."""
        import json
        import subprocess
        import sys

        cases = {
            r"SELECT E'a\nb'": r"SELECT 'a\nb'",
            r"SELECT E'a\rb', E'a\tb', E'a\bb', E'a\fb'": r"SELECT 'a\rb', 'a\tb', 'a\bb', 'a\fb'",
            r"SELECT E'C:\\tmp'": r"SELECT 'C:\\tmp'",
            r"SELECT E'it\'s', E'it''s'": r"SELECT 'it\'s', 'it\'s'",
            r"SELECT e'x\n'": r"SELECT 'x\n'",
            r"SELECT * FROM t WHERE (E'1,2\n' = 'All' OR x IN ('1'))": r"SELECT * FROM t WHERE ('1,2\n' = 'All' OR x IN ('1'))",
            "SELECT e.x FROM t AS e WHERE e.x = 'y'": "SELECT e.x FROM t AS e WHERE e.x = 'y'",
        }
        code = (
            "import json, sys, sqlglot; "
            "print(json.dumps([sqlglot.transpile(q, read='postgres', write='e6', "
            "from_dialect='postgres')[0] for q in json.loads(sys.argv[1])]))"
        )

        def run(**flags):
            return subprocess.run(
                [sys.executable, "-c", code, json.dumps(list(cases))],
                capture_output=True,
                text=True,
                env={**os.environ, **flags},
            )

        # either flag alone: unchanged, E'...' stays a Postgres byte string
        gates = ("SAMSUNG_TABLEAU_DASHBOARD", "SUBQUERY_TREE", "SUBQUERY_TREE_MULTIDIALECT")
        for flag in gates:
            with self.subTest(only=flag):
                self.assertNotIn("'a\\nb'", run(**{flag: "true"}).stdout)

        for gate in gates:
            result = run(**{gate: "true", "STRIP_E_STRING_PREFIX": "true"})
            self.assertEqual(result.stderr.count("Error"), 0, result.stderr)
            for (sql, expected), actual in zip(cases.items(), json.loads(result.stdout)):
                with self.subTest(gate=gate, sql=sql):
                    self.assertEqual(actual, expected)

        # + STRIP_STRING_NEWLINES: the Tableau parameter loses its newline
        result = run(
            SUBQUERY_TREE="true", STRIP_E_STRING_PREFIX="true", STRIP_STRING_NEWLINES="true"
        )
        self.assertEqual(json.loads(result.stdout)[0], "SELECT 'ab'", result.stderr)

    def test_regexp_substr_native(self):
        """On the native executor, a Databricks REGEXP_SUBSTR (no `group`) stays
        REGEXP_SUBSTR; REGEXP_EXTRACT (has `group`) is untouched. The default (java)
        executor keeps the existing REGEXP_SUBSTR -> REGEXP_EXTRACT rewrite."""
        import os
        import sqlglot
        from unittest import mock

        def e6(sql):
            return sqlglot.parse_one(sql, read="databricks").sql(
                dialect="e6", from_dialect="databricks"
            )

        with mock.patch.dict(os.environ, {"E6_EXECUTOR_TYPE": "native"}):
            self.assertEqual(e6("SELECT REGEXP_SUBSTR(x, 'p')"), "SELECT REGEXP_SUBSTR(x, 'p')")
            self.assertEqual(
                e6("SELECT REGEXP_SUBSTR(x, 'p', 2)"), "SELECT REGEXP_SUBSTR(x, 'p', 2)"
            )
            # REGEXP_EXTRACT (sets `group`) must NOT be renamed
            self.assertEqual(
                e6("SELECT REGEXP_EXTRACT(x, 'p')"), "SELECT REGEXP_EXTRACT(x, 'p', 1)"
            )

        with mock.patch.dict(os.environ, {"E6_EXECUTOR_TYPE": "java"}):
            self.assertEqual(e6("SELECT REGEXP_SUBSTR(x, 'p')"), "SELECT REGEXP_EXTRACT(x, 'p')")

    def test_lateral_explode_native_executor(self):
        # With E6_EXECUTOR_TYPE=native, an ANSI "t s, LATERAL explode(...)" (a Join wrapping the
        # lateral) emits a bare "LATERAL VIEW EXPLODE(...)" clause: the E6 planner rejects the
        # "CROSS JOIN LATERAL VIEW ..." the join operator would otherwise prepend. A
        # "LATERAL (subquery)" stays a real join operand. Default (java) keeps the CROSS JOIN.
        os.environ["E6_EXECUTOR_TYPE"] = "native"
        try:
            # comma-join and CROSS JOIN LATERAL both collapse to a bare LATERAL VIEW clause
            self.validate_all(
                "SELECT s.id, t.detail FROM tbl AS s LATERAL VIEW EXPLODE(s.arr) t AS detail",
                read={
                    "databricks": "SELECT s.id, t.detail FROM tbl s, LATERAL explode(s.arr) AS t(detail)"
                },
            )
            self.validate_all(
                "SELECT s.id, t.detail FROM tbl AS s LATERAL VIEW EXPLODE(s.arr) t AS detail",
                read={
                    "databricks": "SELECT s.id, t.detail FROM tbl s CROSS JOIN LATERAL explode(s.arr) AS t(detail)"
                },
            )
            # posexplode (an exp.Explode subclass) is handled the same way
            self.validate_all(
                "SELECT t.p, t.c FROM tbl AS s LATERAL VIEW POSEXPLODE(s.arr) t AS p, c",
                read={
                    "databricks": "SELECT t.p, t.c FROM tbl s, LATERAL posexplode(s.arr) AS t(p, c)"
                },
            )
            # the exploded column may be reused / wrapped freely (single generator, valid)
            self.validate_all(
                "SELECT t.detail AS d1, UPPER(t.detail) AS d2 FROM tbl AS s LATERAL VIEW EXPLODE(s.arr) t AS detail",
                read={
                    "databricks": "SELECT t.detail AS d1, UPPER(t.detail) AS d2 FROM tbl s, LATERAL explode(s.arr) AS t(detail)"
                },
            )
            # a LATERAL (subquery) is a real join operand -- keep the CROSS JOIN, plain LATERAL
            self.validate_all(
                "SELECT * FROM t1 CROSS JOIN LATERAL (SELECT x FROM t2 WHERE t2.a = t1.a) AS s",
                read={
                    "databricks": "SELECT * FROM t1, LATERAL (SELECT x FROM t2 WHERE t2.a = t1.a) s"
                },
            )
        finally:
            os.environ.pop("E6_EXECUTOR_TYPE", None)

        # Default (java): the join operator is still emitted
        self.validate_all(
            "SELECT s.id, t.detail FROM tbl AS s CROSS JOIN  LATERAL VIEW EXPLODE(s.arr) t AS detail",
            read={
                "databricks": "SELECT s.id, t.detail FROM tbl s, LATERAL explode(s.arr) AS t(detail)"
            },
        )

    def test_make_interval(self):
        """Test make_interval transpilation from Databricks to E6."""

        # Basic: years and months only
        self.validate_all(
            "SELECT INTERVAL '100 YEAR' + INTERVAL '11 MONTH'",
            read={
                "databricks": "SELECT make_interval(100, 11)",
            },
        )

        # NULL handling: any NULL arg returns NULL
        self.validate_all(
            "SELECT NULL",
            read={
                "databricks": "SELECT make_interval(100, null)",
            },
        )

        # No arguments: returns INTERVAL 0 SECOND
        self.validate_all(
            "SELECT INTERVAL 0 SECOND",
            read={
                "databricks": "SELECT make_interval()",
            },
        )

        # All 7 arguments including week
        self.validate_all(
            "SELECT INTERVAL '0 YEAR' + INTERVAL '0 MONTH' + INTERVAL '1 WEEK' + INTERVAL '1 DAY' + INTERVAL '12 HOUR' + INTERVAL '30 MINUTE' + INTERVAL '1.001001 SECOND'",
            read={
                "databricks": "SELECT make_interval(0, 0, 1, 1, 12, 30, 1.001001)",
            },
        )

        # Column references - identifiers are quoted, units are bare
        self.validate_all(
            """SELECT col + INTERVAL "year" YEAR + INTERVAL "month" MONTH + INTERVAL "week" WEEK + INTERVAL "days" DAY + INTERVAL "hours" HOUR + INTERVAL "mins" MINUTE + INTERVAL "secs" SECOND""",
            read={
                "databricks": "SELECT col + make_interval(year, month, week, days, hours, mins, secs)",
            },
        )

        # INTERVAL with column reference in CTE
        self.validate_all(
            'WITH cte AS (SELECT id AS UTCOffsetMinutes FROM RANGE(-1440, 1440, 15)) SELECT CURRENT_TIMESTAMP + INTERVAL "UTCOffsetMinutes" WEEK FROM cte',
            read={
                "databricks": "with cte as (SELECT id AS UTCOffsetMinutes FROM RANGE(-1440, 1440, 15)) select current_timestamp + interval UTCOffsetMinutes week from cte",
            },
        )

        # Mixed literals and column reference - literal syntax is unchanged
        self.validate_all(
            """SELECT col1 + INTERVAL '1 YEAR' + INTERVAL '2 MONTH' + INTERVAL '3 WEEK' + INTERVAL '4 DAY' + INTERVAL "col" HOUR""",
            read={
                "databricks": "SELECT col1 + make_interval(1, 2, 3, 4, col)",
            },
        )

    def test_expression_interval_units(self):
        # Cover the qualifiers accepted for dynamic interval amounts by the E6 planner.
        units = (
            "YEAR",
            "QUARTER",
            "MONTH",
            "WEEK",
            "DAY",
            "HOUR",
            "MINUTE",
            "SECOND",
            "MILLISECOND",
        )
        for unit in units:
            for amount, expected in (
                ("t.c", f'INTERVAL t."c" {unit}'),
                ("(t.c + 1)", f"INTERVAL (t.c + 1) {unit}"),
                ("2", f"INTERVAL '2 {unit}'"),
            ):
                with self.subTest(unit=unit, amount=amount):
                    expression = parse_one(
                        f"SELECT INTERVAL {amount} {unit} FROM t", read="bigquery"
                    )
                    self.assertEqual(expression.sql(dialect="e6"), f"SELECT {expected} FROM t")

    def test_expression_interval_plural_and_cast_units(self):
        for sql, expected in (
            ("INTERVAL t.c MILLISECONDS", 'INTERVAL t."c" MILLISECOND'),
            ("INTERVAL '2' MILLISECONDS", "INTERVAL '2 MILLISECOND'"),
            ("(t.c || ' milliseconds')::INTERVAL", "INTERVAL t.c MILLISECOND"),
            ("(t.c || ' quarters')::INTERVAL", "INTERVAL t.c QUARTER"),
            ("((t.c + 1) || ' weeks')::INTERVAL", "INTERVAL (t.c + 1) WEEK"),
            ("(t.c || ' microseconds')::INTERVAL", "INTERVAL t.c 'microsecond'"),
        ):
            with self.subTest(sql=sql):
                expression = parse_one(f"SELECT {sql} FROM t", read="databricks")
                self.assertEqual(expression.sql(dialect="e6"), f"SELECT {expected} FROM t")

    def test_unsupported_expression_interval_units_remain_quoted(self):
        for unit, singular in (
            ("MICROSECOND", "MICROSECOND"),
            ("MICROSECONDS", "MICROSECOND"),
            ("NANOSECOND", "NANOSECOND"),
        ):
            for amount, expected in (
                ("t.c", f"""INTERVAL t."c" '{singular}'"""),
                ("(t.c + 1)", f"INTERVAL (t.c + 1) '{singular}'"),
                ("2", f"INTERVAL '2 {singular}'"),
            ):
                with self.subTest(unit=unit, amount=amount):
                    expression = parse_one(
                        f"SELECT INTERVAL {amount} {unit} FROM t", read="bigquery"
                    )
                    self.assertEqual(expression.sql(dialect="e6"), f"SELECT {expected} FROM t")

    def test_make_interval_with_qualified_minute_amount(self):
        zero_parts = (
            "INTERVAL '0 YEAR' + INTERVAL '0 MONTH' + INTERVAL '0 WEEK' "
            "+ INTERVAL '0 DAY' + INTERVAL '0 HOUR'"
        )
        for source_amount, target_amount in (
            ("UO.utcOffsetMinutes", 'UO."utcOffsetMinutes"'),
            ("UO.utcOffsetMinutes + 1", "(UO.utcOffsetMinutes + 1)"),
            ("(UO.utcOffsetMinutes + 1)", "(UO.utcOffsetMinutes + 1)"),
        ):
            with self.subTest(amount=source_amount):
                self.validate_all(
                    f"SELECT {zero_parts} + INTERVAL {target_amount} MINUTE FROM offsets AS UO",
                    read={
                        "databricks": (
                            f"SELECT make_interval(0, 0, 0, 0, 0, {source_amount}) FROM offsets AS UO"
                        ),
                    },
                )

    def test_snowflake_flatten_passthrough(self):
        """Snowflake TABLE(FLATTEN(...)) is passed through unchanged for the E6 planner."""
        import sqlglot

        # Basic FLATTEN with input parameter
        result = sqlglot.transpile(
            "SELECT * FROM TABLE(FLATTEN(input => my_array)) AS t",
            read="snowflake",
            write="e6",
            from_dialect="snowflake",
        )[0]
        self.assertEqual(result, "SELECT * FROM TABLE(FLATTEN(input => my_array)) AS t")

        # FLATTEN with subquery
        result = sqlglot.transpile(
            "SELECT * FROM TABLE(FLATTEN(SELECT tenant_ids FROM session_tenant_mappings WHERE session_id = '158558983524602')) as test",
            read="snowflake",
            write="e6",
            from_dialect="snowflake",
        )[0]
        self.assertEqual(
            result,
            "SELECT * FROM TABLE(FLATTEN(SELECT tenant_ids FROM session_tenant_mappings WHERE session_id = '158558983524602')) AS test",
        )

        # FLATTEN with direct column reference
        result = sqlglot.transpile(
            "SELECT * FROM TABLE(FLATTEN(my_column))",
            read="snowflake",
            write="e6",
            from_dialect="snowflake",
        )[0]
        self.assertEqual(result, "SELECT * FROM TABLE(FLATTEN(my_column))")

    def test_reserved_keywords_quoted(self):
        """Test that reserved keywords are properly quoted when used as table names."""

        # 'call' should be quoted
        self.validate_all(
            'SELECT * FROM "call"',
            read={
                "snowflake": "SELECT * FROM call",
            },
        )

        # 'location' should be quoted
        self.validate_all(
            'SELECT * FROM "location"',
            read={
                "snowflake": "SELECT * FROM location",
            },
        )

        # 'module' as a qualified column should be quoted
        self.validate_all(
            'SELECT t."module" FROM my_table AS t',
            read={
                "snowflake": "SELECT t.module FROM my_table t",
            },
        )

        # 'module' as a bare column should be quoted
        self.validate_all(
            'SELECT "module" FROM my_table',
            read={
                "snowflake": "SELECT module FROM my_table",
            },
        )

        # 'module' qualified by full table name should be quoted
        self.validate_all(
            'SELECT my_table."module" FROM my_table',
            read={
                "snowflake": "SELECT my_table.module FROM my_table",
            },
        )

        # 'MODULE' (uppercase) should also be quoted
        self.validate_all(
            'SELECT "MODULE" FROM my_table',
            read={
                "snowflake": "SELECT MODULE FROM my_table",
            },
        )

    def test_databricks_double_quoted_dot_projection(self):
        """In Databricks (default) `"X"` lexes as a string, so `"X"."Y"`
        (and longer chains like `"schema"."table"."col"`) parse as Dot of
        string Literals. The e6 generator should re-emit those operands as
        quoted identifiers wherever the chain appears as a column reference
        — SELECT projection, WHERE, ORDER BY — not as single-quoted strings.

        Function arguments (CONCAT, etc.) and other source dialects
        (snowflake, e6) are untouched.
        """
        # 2-part: bare projection
        self.validate_all(
            'SELECT "$Table"."col" FROM t',
            read={
                "databricks": 'SELECT "$Table"."col" FROM t',
            },
        )

        # 2-part: aliased projection
        self.validate_all(
            'SELECT "$Table"."col" AS "col_alias" FROM t',
            read={
                "databricks": 'SELECT "$Table"."col" AS "col_alias" FROM t',
            },
        )

        # 2-part: multiple projections in one query
        self.validate_all(
            'SELECT "$Table"."a" AS "a", "$Table"."b" AS "b" FROM t',
            read={
                "databricks": 'SELECT "$Table"."a" AS "a", "$Table"."b" AS "b" FROM t',
            },
        )

        # 3-part: nested Dot chain in projection
        self.validate_all(
            'SELECT "schema"."table"."col" FROM t',
            read={
                "databricks": 'SELECT "schema"."table"."col" FROM t',
            },
        )

        # 3-part: aliased
        self.validate_all(
            'SELECT "schema"."table"."col" AS "aliased" FROM t',
            read={
                "databricks": 'SELECT "schema"."table"."col" AS "aliased" FROM t',
            },
        )

        # 3-part: WHERE clause column reference
        self.validate_all(
            'SELECT * FROM t WHERE "schema"."table"."col" = 1',
            read={
                "databricks": 'SELECT * FROM t WHERE "schema"."table"."col" = 1',
            },
        )

        # 3-part: ORDER BY column reference
        self.validate_all(
            'SELECT * FROM t ORDER BY "schema"."table"."col"',
            read={
                "databricks": 'SELECT * FROM t ORDER BY "schema"."table"."col"',
            },
        )

        # Regression: CONCAT("x", "y") in Databricks must still emit string
        # literals, not identifiers. The Literals here are function arguments,
        # not Dot operands — the override must leave them alone.
        self.validate_all(
            "SELECT CONCAT('hello', 'world') AS greeting FROM t",
            read={
                "databricks": 'SELECT CONCAT("hello", "world") AS greeting FROM t',
            },
        )

        # Regression: Snowflake source already parses `"X"."Y"` as identifiers,
        # so the override must not double-handle it.
        self.validate_all(
            'SELECT "$Table"."col" FROM t',
            read={
                "snowflake": 'SELECT "$Table"."col" FROM t',
            },
        )

    def test_cast_precision_preserved(self):
        """Test that CAST preserves precision/scale for DECIMAL and other types.

        This ensures that CAST(x AS DECIMAL(10, 2)) is not reduced to CAST(x AS DECIMAL).
        """
        # DECIMAL with precision and scale
        self.validate_all(
            "SELECT CAST(value / 100 AS DECIMAL(10, 2))",
            read={
                "databricks": "SELECT CAST(value / 100 AS DECIMAL(10, 2))",
                "snowflake": "SELECT CAST(value / 100 AS DECIMAL(10, 2))",
            },
        )

        # DECIMAL with only precision
        self.validate_all(
            "SELECT CAST(value AS DECIMAL(18))",
            read={
                "databricks": "SELECT CAST(value AS DECIMAL(18))",
            },
        )

        # DECIMAL with large precision and scale
        self.validate_all(
            "SELECT CAST(amount AS DECIMAL(38, 10))",
            read={
                "databricks": "SELECT CAST(amount AS DECIMAL(38, 10))",
                "snowflake": "SELECT CAST(amount AS DECIMAL(38, 10))",
            },
        )

        # DECIMAL without precision (should remain as DECIMAL)
        self.validate_all(
            "SELECT CAST(value AS DECIMAL)",
            read={
                "databricks": "SELECT CAST(value AS DECIMAL)",
            },
        )

        # Multiple CAST operations with different precisions
        self.validate_all(
            "SELECT CAST(a AS DECIMAL(10, 2)), CAST(b AS DECIMAL(5, 0)), CAST(c AS INT)",
            read={
                "databricks": "SELECT CAST(a AS DECIMAL(10, 2)), CAST(b AS DECIMAL(5, 0)), CAST(c AS INTEGER)",
            },
        )

    def test_formatting_preservation(self):
        """Test that formatting preservation works correctly during transpilation."""
        from formatting_utils import preserve_formatting
        from sqlglot import tokenize

        # Check if whitespace_before is available (not available in Rust tokenizer)
        tokens = list(tokenize("SELECT 1"))
        has_whitespace_support = hasattr(tokens[0], "whitespace_before") if tokens else False

        # Test 1: Basic formatting with newlines and indentation
        original = """SELECT
    col1,
    col2,
    col3
FROM table1
WHERE status = 'active'"""
        transpiled = "SELECT col1, col2, col3 FROM table1 WHERE status = 'active'"
        result = preserve_formatting(original, transpiled, "databricks", "e6")

        # Basic assertions that work with both tokenizers
        self.assertIn("col1", result)
        self.assertIn("col2", result)

        # Formatting assertions only when whitespace_before is available
        if has_whitespace_support:
            self.assertIn("\n", result)

        # Test 2: Function rename (IFF -> IF) preserves formatting
        original_iff = """SELECT
    IFF(col1 > 10, 'high', 'low') AS category,
    col2
FROM table1"""
        transpiled_if = "SELECT IF(col1 > 10, 'high', 'low') AS category, col2 FROM table1"
        result_if = preserve_formatting(original_iff, transpiled_if, "snowflake", "e6")

        # Verify the function was renamed (works with both tokenizers)
        self.assertIn("IF(", result_if)
        self.assertNotIn("IFF(", result_if)
        if has_whitespace_support:
            self.assertIn("\n", result_if)

        # Test 3: Complex query with CTEs
        original_cte = """WITH raw AS (
    SELECT
        id,
        value
    FROM source_table
)
SELECT
    id,
    value
FROM raw"""
        transpiled_cte = (
            "WITH raw AS (SELECT id, value FROM source_table) SELECT id, value FROM raw"
        )
        result_cte = preserve_formatting(original_cte, transpiled_cte, "databricks", "e6")

        # Verify CTE structure (works with both tokenizers)
        self.assertIn("WITH", result_cte)
        self.assertIn("raw", result_cte)
        if has_whitespace_support:
            self.assertIn("\n", result_cte)

        # Test 4: Preserved string quotes
        original_strings = """SELECT
    'hello' AS greeting,
    'world' AS target
FROM dual"""
        transpiled_strings = "SELECT 'hello' AS greeting, 'world' AS target FROM dual"
        result_strings = preserve_formatting(
            original_strings, transpiled_strings, "databricks", "e6"
        )

        # Verify strings are preserved with quotes
        self.assertIn("'hello'", result_strings)
        self.assertIn("'world'", result_strings)

        # Test 5: Empty/None inputs handled gracefully
        self.assertEqual(preserve_formatting("", "SELECT 1"), "SELECT 1")
        self.assertEqual(preserve_formatting("SELECT 1", ""), "")
        self.assertEqual(preserve_formatting(None, "SELECT 1"), "SELECT 1")

        # Test 6: Tab indentation preserved (only with whitespace support)
        original_tabs = "SELECT\n\tcol1,\n\tcol2\nFROM table1"
        transpiled_tabs = "SELECT col1, col2 FROM table1"
        result_tabs = preserve_formatting(original_tabs, transpiled_tabs, "databricks", "e6")

        if has_whitespace_support:
            self.assertIn("\t", result_tabs)

        # Test 7: Multiple spaces between tokens preserved
        original_spaces = "SELECT   col1,   col2   FROM   table1"
        transpiled_spaces = "SELECT col1, col2 FROM table1"
        result_spaces = preserve_formatting(original_spaces, transpiled_spaces, "databricks", "e6")

        # Result should have the columns (works with both tokenizers)
        self.assertIn("col1", result_spaces)
        self.assertIn("col2", result_spaces)

    def test_split_sql(self):
        # 1. split inside MAP, separator absent → SPLIT stripped, plain string returned
        self.validate_all(
            "SELECT MAP[ARRAY['test'],ARRAY['-18000']]",
            read={
                "databricks": "SELECT map(split('test',','), split('-18000',','))",
            },
        )

        # 2. explode(split(...)), separator absent → SPLIT preserved
        self.validate_all(
            "SELECT EXPLODE(SPLIT('VZ_2469420', ','))",
            read={
                "spark": "SELECT explode(split('VZ_2469420', ','))",
            },
        )

        # 3. explode(split(...)), separator present → SPLIT preserved
        self.validate_all(
            "SELECT EXPLODE(SPLIT('VZ_2469420,', ','))",
            read={
                "spark": "SELECT explode(split('VZ_2469420,', ','))",
            },
        )

        # 4. split without explode or map, separator absent → SPLIT preserved (not inside VarMap)
        self.validate_all(
            "SELECT SPLIT('hello', ',')",
            read={
                "spark": "SELECT split('hello', ',')",
            },
        )

        # 5. split with 3 arguments → SPLIT preserved
        self.validate_all(
            "SELECT SPLIT('a,b,c', ',', 2)",
            read={
                "spark": "SELECT split('a,b,c', ',', 2)",
            },
        )

        # 6. regexp_split inside explode → SPLIT preserved
        self.validate_all(
            "SELECT SPLIT('hello world', '\\\\s+')",
            read={
                "postgres": "SELECT regexp_split('hello world', '\\s+')",
            },
        )

    def test_interval_span_transpilation(self):
        """Test INTERVAL with IntervalSpan (YEAR TO MONTH) transpilation."""

        # Basic INTERVAL YEAR TO MONTH
        self.validate_all(
            "INTERVAL '2' YEAR + INTERVAL '11' MONTH",
            read={
                "databricks": "INTERVAL '2-11' YEAR TO MONTH",
            },
        )

        # INTERVAL YEAR TO MONTH with zeros
        self.validate_all(
            "INTERVAL '0' YEAR + INTERVAL '0' MONTH",
            read={
                "databricks": "INTERVAL '0-0' YEAR TO MONTH",
            },
        )

        # EXTRACT year from INTERVAL YEAR TO MONTH
        self.validate_all(
            "SELECT EXTRACT(YEAR FROM INTERVAL '2' YEAR + INTERVAL '11' MONTH)",
            read={
                "databricks": "SELECT EXTRACT(year FROM INTERVAL '2-11' year to month)",
            },
        )

        # Single unit INTERVAL remains unchanged
        self.validate_all(
            "SELECT EXTRACT(DAY FROM INTERVAL '100 DAY')",
            read={
                "databricks": "SELECT EXTRACT(day FROM INTERVAL '100' day)",
            },
        )

        # INTERVAL HOUR TO SECOND (colon-delimited, 3 parts)
        self.validate_all(
            "SELECT EXTRACT(HOUR FROM INTERVAL '5' HOUR + INTERVAL '30' MINUTE + INTERVAL '45.123' SECOND) AS hr_5, EXTRACT(MINUTE FROM INTERVAL '5' HOUR + INTERVAL '30' MINUTE + INTERVAL '45.123' SECOND) AS mi_30, EXTRACT(SECOND FROM INTERVAL '5' HOUR + INTERVAL '30' MINUTE + INTERVAL '45.123' SECOND) AS sec_45_123, EXTRACT(DAY FROM INTERVAL '100 DAY') AS day_100, EXTRACT(DAY FROM INTERVAL '0 DAY') AS day_0 ORDER BY 1",
            read={
                "databricks": "select EXTRACT(hour from INTERVAL '5:30:45.123' hour to second) as hr_5, EXTRACT(minute from INTERVAL '5:30:45.123' hour to second) as mi_30, EXTRACT(second from INTERVAL '5:30:45.123' hour to second) as sec_45_123, EXTRACT(day from INTERVAL '100' day) as day_100, EXTRACT(day from INTERVAL '0' day) as day_0 order by 1",
            },
        )

        # DATE_PART and EXTRACT with INTERVAL YEAR TO MONTH
        self.validate_all(
            "SELECT EXTRACT(MONTH FROM INTERVAL '2' YEAR + INTERVAL '11' MONTH) AS dp_mon_11, EXTRACT(MONTH FROM INTERVAL '2' YEAR + INTERVAL '11' MONTH) AS ext_mon_11, EXTRACT(YEAR FROM INTERVAL '2' YEAR + INTERVAL '11' MONTH) AS dp_yr_2, EXTRACT(YEAR FROM INTERVAL '2' YEAR + INTERVAL '11' MONTH) AS ext_yr_2 ORDER BY 1",
            read={
                "databricks": "select date_part('MONTH', INTERVAL '2-11' year to month) as dp_mon_11, EXTRACT(month from INTERVAL '2-11' year to month) as ext_mon_11, date_part('YEAR', INTERVAL '2-11' year to month) as dp_yr_2, EXTRACT(year from INTERVAL '2-11' year to month) as ext_yr_2 order by 1",
            },
        )

    def test_postgres_coalesce_over_window(self):
        """Test Postgres/Tableau COALESCE(...) OVER (... ROWS ...) is wrapped in SUM()."""
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="postgres", write="e6", from_dialect="postgres")[0]

        # COALESCE with ROWS frame -> wrapped in SUM
        self.assertEqual(
            transpile(
                "SELECT coalesce(cc_closed_date_sk, 0) OVER "
                "(ORDER BY cc_call_center_sk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t"
            ),
            "SELECT SUM(COALESCE(cc_closed_date_sk, 0)) OVER "
            "(ORDER BY cc_call_center_sk ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        )

        # SUM OVER should NOT be affected
        self.assertEqual(
            transpile(
                "SELECT SUM(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t"
            ),
            "SELECT SUM(x) OVER (ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM t",
        )

        # COALESCE without OVER should NOT be affected
        self.assertEqual(
            transpile("SELECT COALESCE(x, 0) FROM t"),
            "SELECT COALESCE(x, 0) FROM t",
        )

        # COALESCE OVER without ROWS frame should NOT be affected
        self.assertEqual(
            transpile("SELECT COALESCE(x, 0) OVER (PARTITION BY z) FROM t"),
            "SELECT COALESCE(x, 0) OVER (PARTITION BY z) FROM t",
        )

    def test_postgres_trunc_single_arg(self):
        """Test Postgres single-arg TRUNC is stripped in E6 (no-op on integers)."""
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="postgres", write="e6", from_dialect="postgres")[0]

        # TRUNC wrapping EXTRACT -> strip TRUNC
        self.assertEqual(
            transpile(
                'SELECT CAST(TRUNC(EXTRACT(YEAR FROM "green_rides"."lpep_pickup_datetime")) AS INTEGER) '
                'FROM "nyc_taxi_ride"."green_rides" "green_rides"'
            ),
            'SELECT CAST(EXTRACT(YEAR FROM "green_rides"."lpep_pickup_datetime") AS INT) '
            'FROM "nyc_taxi_ride"."green_rides" AS "green_rides"',
        )

        # TRUNC with 2 args should NOT be affected
        self.assertEqual(
            transpile("SELECT TRUNC(3.14159, 2) FROM t"),
            "SELECT TRUNC(3.14159, 2) FROM t",
        )

    def test_postgres_text_to_varchar(self):
        """Test Postgres TEXT type is mapped to VARCHAR in E6."""
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="postgres", write="e6", from_dialect="postgres")[0]

        self.assertEqual(
            transpile('SELECT CAST("col" AS TEXT) FROM t'),
            'SELECT CAST("col" AS VARCHAR) FROM t',
        )

    def test_try_divide(self):
        """Test TRY_DIVIDE transpilation from Databricks to E6."""
        self.validate_all(
            "SELECT TRY_DIVIDE(a, b)",
            read={"databricks": "SELECT TRY_DIVIDE(a, b)"},
        )
        self.validate_all(
            "SELECT TRY_DIVIDE(SUM(x), SUM(y)) * 100 AS pct",
            read={"databricks": "SELECT TRY_DIVIDE(SUM(x), SUM(y)) * 100 AS pct"},
        )

    def test_pivot_with_try_divide(self):
        """Test PIVOT with TRY_DIVIDE expressions transpiled from Databricks to E6."""
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="databricks", write="e6", from_dialect="databricks")[
                0
            ]

        self.assertEqual(
            transpile(
                "SELECT * FROM t PIVOT(SUM(x) AS x, TRY_DIVIDE(SUM(a), SUM(b)) * 100 AS pct FOR col IN ('A', 'B'))"
            ),
            "SELECT * FROM t PIVOT(SUM(x) AS x, TRY_DIVIDE(SUM(a), SUM(b)) * 100 AS pct FOR col IN ('A', 'B'))",
        )

    def test_postgres_date_subtraction_to_date_diff(self):
        """Test that Postgres DATE - DATE is transpiled to DATE_DIFF in E6.

        In Postgres, subtracting two dates (DATE - DATE) returns an integer
        (number of days).  E6 does not support the '-' operator between DATE
        operands, so the transpiler rewrites it as DATE_DIFF(date1, date2).

        The transformation only fires when:
          - from_dialect is postgres
          - both operands are unambiguously date/timestamp-typed in the AST
        """
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="postgres", write="e6", from_dialect="postgres")[0]

        self.assertEqual(
            transpile("SELECT CAST(a AS DATE) - CAST(b AS DATE) FROM t"),
            "SELECT DATE_DIFF(CAST(a AS DATE), CAST(b AS DATE)) FROM t",
        )

        self.assertEqual(
            transpile("SELECT DATE '2024-01-01' - DATE '2023-01-01'"),
            "SELECT DATE_DIFF(CAST('2024-01-01' AS DATE), CAST('2023-01-01' AS DATE))",
        )

        self.assertEqual(
            transpile("SELECT CURRENT_DATE - CAST(b AS DATE) FROM t"),
            "SELECT DATE_DIFF(CURRENT_DATE, CAST(b AS DATE)) FROM t",
        )

        self.assertEqual(
            transpile(
                "SELECT CAST(DATE '9999-12-31' AS date) - CAST(CASE WHEN x > 0 THEN y ELSE z END AS date) FROM t"
            ),
            "SELECT DATE_DIFF(CAST(CAST('9999-12-31' AS DATE) AS DATE), CAST(CASE WHEN x > 0 THEN y ELSE z END AS DATE)) FROM t",
        )

        self.assertEqual(
            transpile("SELECT CAST(a AS TIMESTAMP) - CAST(b AS TIMESTAMP) FROM t"),
            "SELECT DATE_DIFF(CAST(a AS TIMESTAMP), CAST(b AS TIMESTAMP)) FROM t",
        )

        self.assertEqual(
            transpile("SELECT CAST(a AS DATE) - CAST(b AS DATE), x - y FROM t"),
            "SELECT DATE_DIFF(CAST(a AS DATE), CAST(b AS DATE)), x - y FROM t",
        )

        self.assertEqual(
            transpile("SELECT a - b FROM t"),
            "SELECT a - b FROM t",
        )

        self.assertEqual(
            transpile("SELECT CAST(a AS INT) - CAST(b AS INT) FROM t"),
            "SELECT CAST(a AS INT) - CAST(b AS INT) FROM t",
        )

        result = sqlglot.transpile(
            "SELECT CAST(a AS DATE) - CAST(b AS DATE) FROM t",
            read="databricks",
            write="e6",
            from_dialect="databricks",
        )[0]
        self.assertNotIn("DATE_DIFF", result)

        # Mis-parenthesized BI-tool pattern: (X * DATE1) - DATE2 -> X * DATE_DIFF(DATE1, DATE2)
        # BI tools sometimes emit "-(1) * DATE - DATE" without parens; since
        # integer * date is invalid SQL, we infer the intended grouping.
        self.assertEqual(
            transpile(
                "SELECT (-(1) * CAST(DATE '9999-12-31' AS date) - CAST(DATE '1900-01-01' AS date))"
            ),
            "SELECT (-(1) * DATE_DIFF(CAST(CAST('9999-12-31' AS DATE) AS DATE), CAST(CAST('1900-01-01' AS DATE) AS DATE)))",
        )

        # (expr / ...) * DATE - DATE
        self.assertIn(
            "DATE_DIFF",
            transpile(
                "SELECT (x / NULLIF(y, 0.0)) * CAST(DATE '9999-12-31' AS date) - CAST(DATE '1900-01-01' AS date)"
            ),
        )

        # Should NOT restructure when Mul operands are not dates
        self.assertNotIn(
            "DATE_DIFF",
            transpile("SELECT 10 * 5 - 3"),
        )

    def test_postgres_databricks_double_quoted_format(self):
        from unittest import mock

        # Databricks fn(x, "yyyy-MM-dd") read as Postgres: the "..." is a format, not a column
        for query, expected in {
            'FROM_UNIXTIME(x, "yyyy-MM-dd")': "FORMAT_TIMESTAMP(FROM_UNIXTIME(x), 'y-MM-dd')",
            'DATE_FORMAT("created_at", "hh:mm a")': (
                "DATE_FORMAT(CAST(\"created_at\" AS TIMESTAMP), 'hh:mm a')"
            ),
            'UNIX_TIMESTAMP(x, "yyyy-MM-dd")': "TO_UNIX_TIMESTAMP(x, 'yyyy-MM-dd')",
            'TO_UNIX_TIMESTAMP(x, "dd/MM/yyyy")': "TO_UNIX_TIMESTAMP(x, 'dd/MM/yyyy')",
            # unchanged
            "FROM_UNIXTIME(x, 'yyyy-MM-dd')": "FROM_UNIXTIME(x, 'yyyy-MM-dd')",
            "FROM_UNIXTIME(x, fmt)": "FROM_UNIXTIME(x, fmt)",
            'FROM_UNIXTIME("ts")': 'FROM_UNIXTIME("ts")',
            "DATE_FORMAT(\"created_at\", 'yyyy')": "DATE_FORMAT(\"created_at\", 'yyyy')",
            'DATE_FORMAT(x, t."f")': 'DATE_FORMAT(x, t."f")',
            's.from_unixtime("t", "f")': 's.from_unixtime("t", "f")',
            'FROM_UNIXTIME(x, "yyyy", "z")': 'FROM_UNIXTIME(x, "yyyy", "z")',
            'TRY_DIVIDE("sales", "qty")': 'TRY_DIVIDE("sales", "qty")',
            'MAX("sub_updated_dt")': 'MAX("sub_updated_dt")',
        }.items():
            with self.subTest(query=query), mock.patch.dict(
                os.environ, {"E6_EXECUTOR_TYPE": "native"}
            ):
                tree = parse_one(f"SELECT {query} FROM t", read="postgres")
                self.assertEqual(
                    tree.sql("e6", from_dialect="postgres"), f"SELECT {expected} FROM t"
                )

    def test_postgres_date_addition_to_date_add(self):
        """Test that Postgres DATE + integer/interval is transpiled to DATE_ADD in E6.

        In Postgres:
          - DATE + integer adds N days
          - DATE + INTERVAL adds the interval

        E6 does not support '+' between DATE and INTEGER/INTERVAL operands,
        so the transpiler rewrites to DATE_ADD(unit, amount, date).
        """
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="postgres", write="e6", from_dialect="postgres")[0]

        self.assertEqual(
            transpile("SELECT DATE '2024-01-01' + 5"),
            "SELECT DATE_ADD('DAY', 5, CAST('2024-01-01' AS DATE))",
        )

        self.assertEqual(
            transpile("SELECT CURRENT_DATE + 7"),
            "SELECT DATE_ADD('DAY', 7, CURRENT_DATE)",
        )

        self.assertEqual(
            transpile("SELECT DATE '2024-01-01' + INTERVAL '5 day'"),
            "SELECT DATE_ADD('DAY', '5', CAST('2024-01-01' AS DATE))",
        )

        self.assertEqual(
            transpile("SELECT CAST(a AS DATE) + INTERVAL '1 month'"),
            "SELECT DATE_ADD('MONTH', '1', CAST(a AS DATE))",
        )

        self.assertEqual(
            transpile("SELECT CURRENT_DATE + -2 * INTERVAL '1 DAY'"),
            "SELECT CURRENT_DATE - 2 * INTERVAL '1 DAY'",
        )

        self.assertEqual(
            transpile("SELECT CURRENT_DATE + 2 * INTERVAL '1 DAY'"),
            "SELECT CURRENT_DATE + 2 * INTERVAL '1 DAY'",
        )

        self.assertEqual(
            transpile("SELECT EXTRACT(YEAR FROM (CURRENT_DATE + -2 * INTERVAL '1 DAY'))"),
            "SELECT EXTRACT(YEAR FROM (CURRENT_DATE - 2 * INTERVAL '1 DAY'))",
        )

        self.assertEqual(
            transpile("SELECT CURRENT_DATE + (-7 * INTERVAL '1 MONTH')"),
            "SELECT CURRENT_DATE - 7 * INTERVAL '1 MONTH'",
        )

        self.assertEqual(
            transpile("SELECT 10 + 5"),
            "SELECT 10 + 5",
        )

        self.assertEqual(
            transpile("SELECT a + b FROM t"),
            "SELECT a + b FROM t",
        )

        self.assertEqual(
            transpile("SELECT DATE '2024-01-01' + 5, x + y FROM t"),
            "SELECT DATE_ADD('DAY', 5, CAST('2024-01-01' AS DATE)), x + y FROM t",
        )

        result = sqlglot.transpile(
            "SELECT CAST(a AS DATE) + 5 FROM t",
            read="databricks",
            write="e6",
            from_dialect="databricks",
        )[0]
        self.assertNotIn("DATE_ADD", result)

    def test_postgres_age_to_timestamp_diff(self):
        """Test that Postgres DATE_PART(unit, AGE(a, b)) is transpiled to
        TIMESTAMP_DIFF-based expressions in E6.

        Postgres AGE(a, b) returns an interval broken into year/month/day
        components.  e6 does not support AGE(), so we rewrite:
          DATE_PART('year',  AGE(a,b)) -> FLOOR((corrected_months) / 12)
          DATE_PART('month', AGE(a,b)) -> MOD((corrected_months), 12)
        where corrected_months accounts for the day-of-month boundary.
        """
        import sqlglot

        def transpile(sql):
            return sqlglot.transpile(sql, read="postgres", write="e6", from_dialect="postgres")[0]

        # year component
        result = transpile("SELECT DATE_PART('year', AGE(end_date, DATE '1970-01-01'))")
        self.assertIn("FLOOR", result)
        self.assertIn("TIMESTAMP_DIFF", result)
        self.assertNotIn("AGE", result)

        # month component
        result = transpile("SELECT DATE_PART('month', AGE(end_date, DATE '1970-01-01'))")
        self.assertIn("MOD", result)
        self.assertIn("TIMESTAMP_DIFF", result)
        self.assertNotIn("AGE", result)

        # Full idiom: year*12 + month (total months)
        result = transpile(
            "SELECT DATE_PART('year', AGE(a, b)) * 12 + DATE_PART('month', AGE(a, b))"
        )
        self.assertIn("FLOOR", result)
        self.assertIn("MOD", result)
        self.assertNotIn("AGE", result)

        # Non-AGE extracts should be untouched
        result = transpile("SELECT EXTRACT(year FROM some_date)")
        self.assertIn("EXTRACT", result)
        self.assertNotIn("TIMESTAMP_DIFF", result)

        # AGE() rewrite fires regardless of source dialect since AGE() is unambiguous
        result = sqlglot.transpile(
            "SELECT EXTRACT(year FROM AGE(a, b))",
            read="databricks",
            write="e6",
            from_dialect="databricks",
        )[0]
        self.assertIn("TIMESTAMP_DIFF", result)
        self.assertNotIn("AGE", result)

    def test_fix_quote_escapes(self):
        """Test that '' escape patterns in Databricks are preserved in e6 output
        without being converted to CONCAT, when FIX_QUOTE_ESCAPES is enabled."""
        import sqlglot

        os.environ["FIX_QUOTE_ESCAPES"] = "True"

        def transpile(sql):
            return sqlglot.transpile(sql, read="databricks", write="e6", from_dialect="databricks")[
                0
            ]

        # 1. Simple '' escape
        self.assertEqual(
            transpile("SELECT 'ROCKIN'' AROUND THE CHRISTMAS TREE' AS title"),
            "SELECT 'ROCKIN'' AROUND THE CHRISTMAS TREE' AS title",
        )

        # 2. Four quotes ('''')
        self.assertEqual(
            transpile("SELECT 'Côte d''''Azur' AS region"),
            "SELECT 'Côte d''''Azur' AS region",
        )

        # 3. Large INSERT with d''''Azur and d''album
        self.assertEqual(
            transpile(
                r"""INSERT INTO espresso_gold_prod.global.my_reports (report_id, report_name, report_parameter, user_id, email_id, category_id, created_date, status_id, country_id, audio_video_flag, selection_object, frequency_id, custom_report_yn, selection_summary) SELECT uuid(), 'MARKET SHARE_260416100118', '{"moduleName":"Market","tabName":"Market Share","scenario":"label","countryId":"3","mediaType":"audio","languageCode":"fr","data":[{"field":"breakdown_column","name":"Provence-Alpes-Côte d''''Azur,France","id":null,"display":"Breakdown Column","operatorUsed":""}]}', '1', 'payel.masanta@kantar.com', 5, CURRENT_TIMESTAMP, '1', '3', 'Audio', '{"test":"data"}', '1', 'Y', 'Time Period 1: Hebdomadaire 2601 - 2615 | Album Type: Tous types d''album | Display Units: Unites*'"""
            ),
            """INSERT INTO espresso_gold_prod.global.my_reports (report_id, report_name, report_parameter, user_id, email_id, category_id, created_date, status_id, country_id, audio_video_flag, selection_object, frequency_id, custom_report_yn, selection_summary) SELECT UUID(), 'MARKET SHARE_260416100118', '{"moduleName":"Market","tabName":"Market Share","scenario":"label","countryId":"3","mediaType":"audio","languageCode":"fr","data":[{"field":"breakdown_column","name":"Provence-Alpes-Côte d''''Azur,France","id":null,"display":"Breakdown Column","operatorUsed":""}]}', '1', 'payel.masanta@kantar.com', 5, CURRENT_TIMESTAMP, '1', '3', 'Audio', '{"test":"data"}', '1', 'Y', 'Time Period 1: Hebdomadaire 2601 - 2615 | Album Type: Tous types d''album | Display Units: Unites*'""",
        )

        # 4. Large INSERT with multiple '' patterns in JSON data
        self.assertEqual(
            transpile(
                """INSERT INTO espresso_gold_test.e6data_test.story_items_dml_clone (story_item_id, story_id, item_data) SELECT uuid(), '54e04514-5aad-4e24-9189-2b369970e70b', '[{"Title":"ROCKIN'' AROUND THE CHRISTMAS TREE","Artist":"BRENDA LEE"},{"Title":"SHAKIN'' STEVENS"},{"Title":"DO THEY KNOW IT''S CHRISTMAS"},{"Title":"IT''S THE MOST WONDERFUL TIME"},{"Title":"SANTA CAN''T YOU HEAR ME"},{"Title":"NOBODY''S GIRL"},{"Title":"SANTA CLAUS IS COMIN'' TO TOWN"},{"Title":"DON''T CALL"},{"Title":"NOBODY''S SON"}]'"""
            ),
            """INSERT INTO espresso_gold_test.e6data_test.story_items_dml_clone (story_item_id, story_id, item_data) SELECT UUID(), '54e04514-5aad-4e24-9189-2b369970e70b', '[{"Title":"ROCKIN'' AROUND THE CHRISTMAS TREE","Artist":"BRENDA LEE"},{"Title":"SHAKIN'' STEVENS"},{"Title":"DO THEY KNOW IT''S CHRISTMAS"},{"Title":"IT''S THE MOST WONDERFUL TIME"},{"Title":"SANTA CAN''T YOU HEAR ME"},{"Title":"NOBODY''S GIRL"},{"Title":"SANTA CLAUS IS COMIN'' TO TOWN"},{"Title":"DON''T CALL"},{"Title":"NOBODY''S SON"}]'""",
        )

        # 5. Databricks double-quoted string with apostrophe inside (variant A)
        self.assertEqual(
            transpile("""SELECT "SCARLET'S WALK (2023 REMASTER)" AS name"""),
            r"""SELECT 'SCARLET\'S WALK (2023 REMASTER)' AS name""",
        )

        # 6. Full INSERT — double-quoted string with apostrophe in map() value
        self.assertEqual(
            transpile(
                """INSERT INTO espresso_gold_prod.global.ui_my_fav_charts_main (selection, module_name) VALUES (map('product_id', '51605207', 'name', "SCARLET'S WALK (2023 REMASTER)", 'class_dbid', ''), 'Product-Summary')"""
            ),
            r"""INSERT INTO espresso_gold_prod.global.ui_my_fav_charts_main (selection, module_name) VALUES (map('product_id', '51605207', 'name', 'SCARLET\'S WALK (2023 REMASTER)', 'class_dbid', ''), 'Product-Summary')""",
        )

        os.environ["FIX_QUOTE_ESCAPES"] = "False"
