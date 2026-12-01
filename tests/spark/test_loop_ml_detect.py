"""Executed against a local Iceberg catalog: the loop's ML detect app
(loop_ml_detect.py).

One fresh interpreter (its own JVM) runs every check on the small pipeline of
forty customers the train test builds. A model is trained and promoted by the
train app, then the scorer is run the ways an iteration can go: no model in
production, no month completed since the last iteration, and a new complete
month, whose scores must cover every customer unit the features have, carry
the model's version, and replace the iteration's partition on a rerun without
touching another iteration's.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import json
import sys

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")


def test_loop_ml_detect_end_to_end(tmp_path, spark_subprocess, spark_jars):
    proc = spark_subprocess(__file__, tmp_path, spark_jars.classpath, timeout=1800)
    assert "CHECK OK" in proc.stdout


def _check(spark, warehouse):
    import loop_common
    import loop_features
    import loop_ml_detect
    import loop_train
    from test_loop_train import (
        ALERT_SCHEMA,
        PERIODS,
        RUN,
        TXN_SCHEMA,
        _alert_rows,
        _run,
        _tag,
        _txn_rows,
    )

    from lakebench.metrics import loop_record

    for ns in ("silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{ns}")
    spark.createDataFrame(_txn_rows(2022, 3) + _txn_rows(2022, 4), TXN_SCHEMA).writeTo(
        "lakehouse.silver.transactions"
    ).create()
    spark.createDataFrame(
        [(c, True, "US", "person", "low") for c in range(1, 41)]
        + [(1000 + c, False, "US", None, None) for c in range(1, 41)],
        "entity_id BIGINT, is_customer BOOLEAN, country STRING, customer_type STRING, "
        "crr_tier STRING",
    ).writeTo("lakehouse.silver.entities").create()
    spark.createDataFrame(
        _alert_rows(2022, 3, 39) + _alert_rows(2022, 4, 38), ALERT_SCHEMA
    ).writeTo("lakehouse.gold.alert_dispositions").create()
    pipeline = ["silver.transactions", "silver.entities", "gold.alert_dispositions"]

    run_dir = f"file://{warehouse}/_ml_loop/runs/{RUN}/"
    base = {
        "LB_ICEBERG_CATALOG": "lakehouse",
        "GOLD_BUCKET": "gold",
        "LB_LOOP_RUN_ID": RUN,
        "LB_LOOP_RUN_DIR": run_dir,
        "LB_LOOP_CONFIG_JSON": json.dumps({"seed": 7, "model": {"train_max_rows": 20_000_000}}),
    }

    def detect(k, periods, **over):
        env = {
            **base,
            "LB_LOOP_ITERATION": str(k),
            "LB_LOOP_PERIODS_JSON": json.dumps(periods),
            **over,
        }
        return loop_record.parse_loop_lines(_run(loop_ml_detect, env), strict=True)

    def scores():
        return spark.table("lakehouse.loops.ml_scores")

    # -- no model in production: the app skips and writes nothing ------------------
    fresh = f"file://{warehouse}/_ml_loop/runs/fresh/"
    assert detect(3, PERIODS[:2], LB_LOOP_RUN_DIR=fresh) == [
        {"event": "skip", "stage": "ml-detect", "k": 3, "reason": "no production model"}
    ]
    # A stale run left rows in the scores table (it is never dropped): the first
    # write of this run removes them, and keeps nothing of theirs.
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.loops")
    spark.sql(loop_ml_detect.DDL_TEMPLATE.format(table="lakehouse.loops.ml_scores"))
    spark.createDataFrame(
        [("stale-run", 3, 1, "2022-05", 0.5, "v1"), ("stale-run", 9, 2, "2022-09", 0.5, "v1")],
        "run_id STRING, iteration INT, entity_id BIGINT, month STRING, score DOUBLE, "
        "model_version STRING",
    ).writeTo("lakehouse.loops.ml_scores").append()

    # -- a model in production, from the train app's first iteration ---------------
    _tag(spark, loop_common.tag_name(2, RUN), pipeline)
    train_env = {**base, "LB_LOOP_ITERATION": "2", "LB_LOOP_PERIODS_JSON": json.dumps(PERIODS[:2])}
    [decision] = loop_record.parse_loop_lines(_run(loop_train, train_env), strict=True)
    assert decision["promoted"] is True and decision["version_in_production"] == "v2"

    # The newest transaction is still in April, the month the periods say the
    # last iteration ended in: nothing has become complete.
    assert detect(3, PERIODS[:2]) == [
        {"event": "skip", "stage": "ml-detect", "k": 3, "reason": "no new complete month"}
    ]
    assert spark.table("lakehouse.loops.ml_scores").where(f"run_id = '{RUN}'").count() == 0

    # -- a new complete month: May is complete once June has begun -------------------
    spark.createDataFrame(_txn_rows(2022, 5) + _txn_rows(2022, 6), TXN_SCHEMA).writeTo(
        "lakehouse.silver.transactions"
    ).append()
    assert detect(3, PERIODS[:2]) == []  # scored: the app prints no event
    assert scores().where("run_id = 'stale-run'").count() == 0
    got = scores()
    assert got.columns == ["run_id", "iteration", "entity_id", "month", "score", "model_version"]
    rows = got.collect()
    assert {(r["run_id"], r["iteration"], r["month"], r["model_version"]) for r in rows} == {
        (RUN, 3, "2022-05", "v2")
    }
    # Scores cover every customer unit the features have for the month, once.
    units = loop_features.feature_frame(
        spark, ["2022-05"], first_month="2021-01", newest_month="2022-06"
    )
    want = sorted(
        (r["entity_id"], r["month"]) for r in units.select("entity_id", "month").collect()
    )
    assert sorted((r["entity_id"], r["month"]) for r in rows) == want
    assert len(want) == 40
    # The score is the probability rounded to two decimals.
    assert all(0.0 <= r["score"] <= 1.0 and round(r["score"], 2) == r["score"] for r in rows)

    # The table is Iceberg v2 and partitioned by iteration.
    props = {
        r["key"]: r["value"]
        for r in spark.sql("SHOW TBLPROPERTIES lakehouse.loops.ml_scores").collect()
    }
    assert props["format-version"] == "2"
    parts = spark.table("lakehouse.loops.ml_scores.partitions").schema["partition"]
    assert parts.dataType.fieldNames() == ["iteration"]

    # A rerun of the iteration replaces its partition and leaves another
    # iteration's alone.
    spark.createDataFrame(
        [(RUN, 9, 1, "2022-09", 0.5, "v9")],
        "run_id STRING, iteration INT, entity_id BIGINT, month STRING, score DOUBLE, "
        "model_version STRING",
    ).writeTo("lakehouse.loops.ml_scores").append()
    assert detect(3, PERIODS[:2]) == []
    assert scores().where("iteration = 3").count() == 40
    assert scores().where("iteration = 9").count() == 1


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <warehouse> <jars>), which puts the
    # scripts on PYTHONPATH.
    from test_loop_train import _session

    _spark = _session(sys.argv[1], sys.argv[2])
    try:
        _check(_spark, sys.argv[1])
    finally:
        _spark.stop()
    print("CHECK OK")
