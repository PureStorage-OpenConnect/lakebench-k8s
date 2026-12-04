"""Executed against a local Iceberg catalog: the loop's tag app (loop_tag.py)
and the helpers it shares with the loop's other apps (loop_common.py).

One fresh interpreter (its own JVM) runs every check on a small hand-built
pipeline: tags on every table the pipeline wrote and none on the tables it did
not, the ``tag`` and ``period`` events, the first iteration dropping leftover
loop tags (and only those), a later iteration leaving them alone, the contracts
failing with their reason, and the helpers.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import contextlib
import io
import os
import sys

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")

RUN = "run-20261101-000000-abc123"


def test_loop_tag_end_to_end(tmp_path, spark_subprocess, spark_jars):
    proc = spark_subprocess(__file__, tmp_path, spark_jars.classpath, timeout=900)
    assert "CHECK OK" in proc.stdout


def _session(warehouse, jars):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars", jars)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.type", "hadoop")
        .config("spark.sql.catalog.lakehouse.warehouse", str(warehouse))
        .getOrCreate()
    )


def _txns(spark, days):
    """Rows of silver.transactions: (id, txn_timestamp) one per entry of *days*."""
    from datetime import datetime

    return spark.createDataFrame(
        [(i, datetime.strptime(d, "%Y-%m-%d %H:%M:%S")) for i, d in enumerate(days)],
        "id BIGINT, txn_timestamp TIMESTAMP",
    )


def _refs(spark, table):
    rows = spark.sql(f"SELECT name, type, snapshot_id FROM lakehouse.{table}.refs").collect()
    return {r["name"]: (r["type"], r["snapshot_id"]) for r in rows}


def _run(module, env):
    """Run *module*.main() with *env* set; returns what it printed."""
    saved = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    out = io.StringIO()
    try:
        with contextlib.redirect_stdout(out):
            module.main()
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    return out.getvalue()


def _check(spark, warehouse):
    import loop_common
    import loop_tag
    from pyspark.sql import functions as F

    from lakebench.metrics import loop_record

    for ns in ("silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{ns}")
    # The pipeline wrote silver.transactions (two commits), silver.entities and
    # gold.alerts; it wrote nothing else, so the other tables do not exist.
    _txns(spark, ["2021-01-03 10:00:00", "2021-02-10 11:30:00"]).writeTo(
        "lakehouse.silver.transactions"
    ).create()
    spark.sql(
        "INSERT INTO lakehouse.silver.transactions VALUES (9, TIMESTAMP '2022-04-09 23:59:59')"
    )
    spark.createDataFrame([(1, "a")], "entity_id BIGINT, name STRING").writeTo(
        "lakehouse.silver.entities"
    ).create()
    spark.createDataFrame([(1, 5)], "entity_id BIGINT, alerts INT").writeTo(
        "lakehouse.gold.alerts"
    ).create()

    env = {
        "LB_ICEBERG_CATALOG": "lakehouse",
        "LB_LOOP_RUN_ID": RUN,
        "LB_LOOP_ITERATION": "1",
        "LB_LOOP_RUN_DIR": f"file://{warehouse}/_ml_loop/runs/{RUN}/",
        "LB_LOOP_CONFIG_JSON": "{}",
    }
    os.environ.update(env)
    tag1 = loop_common.tag_name(1)
    tag2 = loop_common.tag_name(2)

    # A run that was interrupted left its tags; a tag that is not the loop's stays.
    for table in ("silver.transactions", "gold.alerts"):
        snap = _refs(spark, table)["main"][1]
        spark.sql(
            f"ALTER TABLE lakehouse.{table} CREATE TAG lbl_oldrun_deadbeef_c1 AS OF VERSION {snap}"
        )
        spark.sql(f"ALTER TABLE lakehouse.{table} CREATE TAG release_2026 AS OF VERSION {snap}")

    # -- iteration 1 ------------------------------------------------------
    out = _run(loop_tag, {})
    events = loop_record.parse_loop_lines(out, strict=True)
    tags = {e["table"]: e for e in events if e["event"] == "tag"}
    assert set(tags) == {"silver.transactions", "silver.entities", "gold.alerts"}, tags
    for table, e in tags.items():
        refs = _refs(spark, table)
        assert refs[tag1] == ("TAG", refs["main"][1]) == ("TAG", e["snapshot_id"]), (table, refs)
        assert e["k"] == 1 and e["stage"] == "tag" and e["committed_at"].startswith("20")
    assert tags["silver.transactions"]["total_records"] == 3
    assert tags["gold.alerts"]["total_records"] == 1
    # A table the pipeline did not write is not tagged, and nothing names it.
    assert "gold.cases" not in tags and not loop_common.table_present(spark, "gold.cases")
    # The first iteration dropped the leftovers; only the loop's tags went.
    for table in tags:
        refs = _refs(spark, table)
        assert "lbl_oldrun_deadbeef_c1" not in refs, table
    assert "release_2026" in _refs(spark, "silver.transactions")
    assert "release_2026" in _refs(spark, "gold.alerts")
    # The period of the history at the tag, in UTC.
    [period] = [e for e in events if e["event"] == "period"]
    assert (period["k"], period["min_ts"], period["max_ts"]) == (
        1,
        "2021-01-03T10:00:00",
        "2022-04-09T23:59:59",
    )
    assert [e["event"] for e in events].count("tag") == 3 and events[-1]["event"] == "period"

    # -- iteration 2: another commit, and the first tags stay ------------------
    spark.sql(
        "INSERT INTO lakehouse.silver.transactions VALUES (10, TIMESTAMP '2022-05-20 08:00:00')"
    )
    spark.sql("ALTER TABLE lakehouse.silver.entities CREATE TAG lbl_stray_c1 RETAIN 1 DAYS")
    first_snapshot = _refs(spark, "silver.transactions")[tag1][1]
    out = _run(loop_tag, {"LB_LOOP_ITERATION": "2"})
    events = loop_record.parse_loop_lines(out, strict=True)
    refs = _refs(spark, "silver.transactions")
    assert refs[tag1][1] == first_snapshot, "iteration 1's tag moved"
    assert refs[tag2][1] == refs["main"][1] != first_snapshot
    assert "lbl_stray_c1" in _refs(spark, "silver.entities"), "only iteration 1 drops leftovers"
    [period] = [e for e in events if e["event"] == "period"]
    assert (period["k"], period["max_ts"]) == (2, "2022-05-20T08:00:00")
    # The tagged snapshot reads back as it was: the first iteration's three rows.
    assert loop_common.read_at_tag(spark, "lakehouse.silver.transactions", tag1).count() == 3
    # Tagging again replaces the tag instead of failing.
    _run(loop_tag, {"LB_LOOP_ITERATION": "2"})
    assert _refs(spark, "silver.transactions")[tag2][0] == "TAG"

    # -- the contracts ------------------------------------------------------
    spark.sql(
        "CREATE TABLE lakehouse.silver.empty_txns (id BIGINT, txn_timestamp TIMESTAMP) USING iceberg"
    )
    try:
        _run(loop_tag, {"LB_FINANCIAL_SILVER_TRANSACTIONS": "silver.empty_txns"})
    except loop_common.LoopContractError as e:
        assert "silver.empty_txns was not tagged" in str(e), e
    else:
        raise AssertionError("an empty history was tagged")
    try:
        _run(loop_tag, {"LB_FINANCIAL_GOLD_ALERTS": "gold.not_written"})
    except loop_common.LoopContractError as e:
        assert "gold.not_written was not tagged" in str(e), e
    else:
        raise AssertionError("a pipeline without alerts was tagged")
    try:
        loop_common.env("LB_LOOP_NOT_SET")
    except loop_common.LoopContractError as e:
        assert "LB_LOOP_NOT_SET is not set" in str(e)
    else:
        raise AssertionError("a missing variable was read")

    # -- helpers shared with the other loop apps ------------------------------
    ids = spark.range(40).withColumn("v", F.col("id") * 2)
    again = {r["id"] for r in loop_common.pick(ids.repartition(1), 5, "id").collect()}
    assert len(again) == 5
    assert again == {r["id"] for r in loop_common.pick(ids.repartition(7), 5, "id").collect()}
    assert again != {r["id"] for r in loop_common.pick(ids, 5, "id", seed=1).collect()}

    recent = loop_common.lookback(
        _txns(
            spark,
            [
                "2021-02-14 23:00:00",
                "2021-02-15 00:00:00",
                "2022-03-31 12:00:00",
                "2022-05-01 00:00:00",
            ],
        ),
        "2022-04-01",
    )
    assert sorted(r["id"] for r in recent.collect()) == [1, 2, 3]

    # Read from a table: a frame built in the driver folds its columns away
    # before the plan is optimised.
    ids.withColumn("simulated_truth", F.col("id") % 2 == 0).writeTo(
        "lakehouse.silver.truth_t"
    ).create()
    truth = spark.table("lakehouse.silver.truth_t")
    assert loop_common.allowed_columns(truth, ["id", "v"]).columns == ["id", "v"]
    for bad in (
        lambda: loop_common.allowed_columns(truth, ["id", "simulated_truth"]),
        lambda: loop_common.allowed_columns(truth.where("simulated_truth"), ["id", "v"]),
    ):
        try:
            bad()
        except loop_common.LoopContractError as e:
            assert "truth column read" in str(e)
        else:
            raise AssertionError("a truth column was read")

    # A loop table is dropped and recreated on the first iteration only.
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.loops")
    ddl = (
        "CREATE TABLE IF NOT EXISTS lakehouse.loops.scratch "
        "(run_id STRING, iteration INT) USING iceberg"
    )
    assert loop_common.recreate(spark, "scratch", ddl) == loop_common.loop_table("scratch")
    spark.sql("INSERT INTO lakehouse.loops.scratch VALUES ('r', 1)")
    loop_common.recreate(spark, "scratch", ddl)
    assert spark.table("lakehouse.loops.scratch").count() == 0
    spark.sql("INSERT INTO lakehouse.loops.scratch VALUES ('r', 1)")
    os.environ["LB_LOOP_ITERATION"] = "2"
    loop_common.recreate(spark, "scratch", ddl)
    assert spark.table("lakehouse.loops.scratch").count() == 1


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <warehouse> <jars>), which puts the
    # scripts on PYTHONPATH.
    _spark = _session(sys.argv[1], sys.argv[2])
    try:
        _check(_spark, sys.argv[1])
    finally:
        _spark.stop()
    print("CHECK OK")
