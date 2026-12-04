"""Executed against a local Iceberg catalog: the loop's cleanup app
(loop_cleanup.py).

One fresh interpreter (its own JVM) runs every check on a small hand-built
pipeline whose tables carry loop tags: every loop tag is dropped and nothing
else, the snapshots only those tags held are expired while the tag of another
purpose keeps its own, the run's scratch prefix is deleted, a table the pipeline
did not write is left alone, and a tag that cannot be dropped fails the app
with the tables that still have one.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import contextlib
import io
import os
import sys
import time

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")

RUN = "run-20261101-000000-abc123"


def test_loop_cleanup_end_to_end(tmp_path, spark_subprocess, spark_jars):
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


def _refs(spark, table):
    rows = spark.sql(f"SELECT name, type, snapshot_id FROM lakehouse.{table}.refs").collect()
    return {r["name"]: (r["type"], r["snapshot_id"]) for r in rows}


def _snapshots(spark, table):
    return [
        r["snapshot_id"]
        for r in spark.sql(f"SELECT snapshot_id FROM lakehouse.{table}.snapshots").collect()
    ]


def _build(spark, table, commits):
    """*table* with *commits* commits; returns its snapshot ids, oldest first."""
    spark.sql(f"CREATE TABLE lakehouse.{table} (id BIGINT) USING iceberg")
    for i in range(commits):
        spark.sql(f"INSERT INTO lakehouse.{table} VALUES ({i})")
    return [
        r["snapshot_id"]
        for r in spark.sql(
            f"SELECT snapshot_id FROM lakehouse.{table}.snapshots ORDER BY committed_at"
        ).collect()
    ]


def _check(spark, warehouse):
    import loop_cleanup
    import loop_common

    for ns in ("silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{ns}")
    tables = ("silver.transactions", "silver.entities", "gold.alerts")
    snaps = {t: _build(spark, t, 4) for t in tables}
    assert all(len(v) == 4 for v in snaps.values())
    tags = (loop_common.tag_name(1, RUN), loop_common.tag_name(2, RUN))
    for table, ids in snaps.items():
        # Each iteration's tag holds an older snapshot; another tag holds the
        # newest one and is not the loop's.
        spark.sql(f"ALTER TABLE lakehouse.{table} CREATE TAG {tags[0]} AS OF VERSION {ids[0]}")
        spark.sql(f"ALTER TABLE lakehouse.{table} CREATE TAG {tags[1]} AS OF VERSION {ids[1]}")
        spark.sql(f"ALTER TABLE lakehouse.{table} CREATE TAG release_2026 AS OF VERSION {ids[3]}")

    scratch = os.path.join(warehouse, "_ml_loop", "scratch", RUN)
    os.makedirs(scratch)
    with open(os.path.join(scratch, "part-0.parquet"), "w") as f:
        f.write("x")
    other_run = os.path.join(warehouse, "_ml_loop", "scratch", "another-run")
    os.makedirs(other_run)
    with open(os.path.join(other_run, "keep"), "w") as f:
        f.write("x")

    os.environ.update(
        {
            "LB_ICEBERG_CATALOG": "lakehouse",
            "LB_LOOP_RUN_ID": RUN,
            "LB_LOOP_ITERATION": "3",
            "LB_LOOP_RUN_DIR": f"file://{warehouse}/_ml_loop/runs/{RUN}/",
        }
    )
    assert loop_common.scratch_uri() == f"file://{warehouse}/_ml_loop/scratch/{RUN}/"
    # The expire statement is the maintenance builder's, at a zero threshold.
    stmt = loop_cleanup.expire_statement("silver.transactions")
    assert stmt.startswith("CALL lakehouse.system.expire_snapshots(table => 'silver.transactions'")
    assert "remove_orphan_files" not in stmt

    # A tag that cannot be dropped fails the app with the tables that keep one.
    real_drop = loop_cleanup.drop_loop_tags
    loop_cleanup.drop_loop_tags = lambda spark, table: []
    try:
        loop_cleanup.cleanup(spark)
    except loop_common.LoopContractError as e:
        assert str(e) == "loop tags remain on gold.alerts, silver.entities, silver.transactions", e
    else:
        raise AssertionError("cleanup passed with loop tags left")
    finally:
        loop_cleanup.drop_loop_tags = real_drop
    # That run reached the scratch prefix too; put it back for the real one.
    os.makedirs(scratch, exist_ok=True)
    with open(os.path.join(scratch, "part-0.parquet"), "w") as f:
        f.write("x")

    # The expire statement works at the second, so let the commits age past it.
    time.sleep(2)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        dropped, expired = loop_cleanup.cleanup(spark)
    assert (dropped, expired) == (6, 3), (dropped, expired)

    for table, ids in snaps.items():
        refs = _refs(spark, table)
        assert not [n for n in refs if n.startswith("lbl_")], (table, refs)
        # The tag of another purpose, and the snapshot it holds, stay.
        assert refs["release_2026"] == ("TAG", ids[3]), (table, refs)
        # What only the loop's tags held, and the untagged commits, expired.
        left = set(_snapshots(spark, table))
        assert left == {ids[3]}, (table, left, ids)
    # Data is intact.
    assert spark.table("lakehouse.silver.transactions").count() == 4
    # The run's scratch prefix is gone; another run's is not.
    assert not os.path.exists(scratch)
    assert os.path.exists(os.path.join(other_run, "keep"))
    # Tables the pipeline did not write are not touched, and none was created.
    assert not loop_common.table_present(spark, "gold.cases")
    # With nothing left to drop it is a no-op that still passes.
    assert loop_cleanup.cleanup(spark) == (0, 3)


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <warehouse> <jars>), which puts the
    # scripts on PYTHONPATH.
    _spark = _session(sys.argv[1], sys.argv[2])
    try:
        _check(_spark, sys.argv[1])
    finally:
        _spark.stop()
    print("CHECK OK")
