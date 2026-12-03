"""Executed against a local Iceberg catalog: the loop's train app
(loop_train.py) and the features it shares with the loop's later scorer
(loop_features.py).

One fresh interpreter (its own JVM) runs every check on a small hand-built
pipeline of forty customers over three months: the features pinned against the
fidelity gate's own silver adapter, the labels read through the allowed
columns only (the fixture's dispositions carry the truth columns, and the
analysed plan must not touch them), the first challenger promoted and
``production.json`` written, a second iteration judged against the model in
production, the iterations that skip or record an unknown decision, and the
pointer replaced through the Hadoop file system.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import re
import sys
from datetime import datetime

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")

RUN = "run-20261101-000000-abc123"
TRUTH = ("simulated_truth", "analyst_correct", "qa_disposition", "qa_disagrees")
#: The newest transaction of each iteration: month 15 of the corpus after the
#: first, month 16 after the second, month 17 after the third.
PERIODS = [
    {"k": 1, "min_ts": "2021-01-03T10:00:00", "max_ts": "2022-04-09T10:00:00"},
    {"k": 2, "min_ts": "2021-01-03T10:00:00", "max_ts": "2022-05-09T10:00:00"},
    {"k": 3, "min_ts": "2021-01-03T10:00:00", "max_ts": "2022-06-09T10:00:00"},
]


def test_loop_train_end_to_end(tmp_path, spark_subprocess, spark_jars):
    proc = spark_subprocess(__file__, tmp_path, spark_jars.classpath, timeout=1800)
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


def _txn_rows(year, month):
    """Every customer pays a non-customer once in the month, an amount that
    grows with the customer's id."""
    return [
        (
            f"u-{year}{month}-{c}",
            c,
            1000 + c,
            datetime(year, month, 1 + c % 27, 12),
            100.0 * c,
            "USD",
            100.0 * c,
        )
        for c in range(1, 41)
    ]


def _alert_rows(year, month, ml_customer):
    """The month's alerts: customers 31 to 40 escalated, 1 to 5 closed with no
    action, a non-customer and another run's alert that must not count, one
    model alert, and in month 15 customer 6's alert still waiting for review."""
    rows = []

    def add(rule, entity, day, disposition, queue, *, customer=True, run=RUN, truth=True):
        rows.append(
            (
                f"a-{year}{month}-{len(rows)}",
                rule,
                entity,
                customer,
                datetime(year, month, day, 9),
                disposition,
                queue,
                truth,
                True,
                "escalate",
                False,
                run,
                1,
            )
        )

    for c in range(31, 41):
        add("W1_structuring", c, 3 + c % 20, "escalated", "closed")
    for c in range(1, 6):
        add("W2_rapid_movement", c, 4, "closed_nfa", "closed", truth=False)
    add("W1_structuring", 1001, 5, "escalated", "closed", customer=False)
    add("W1_structuring", 1, 6, "escalated", "closed", run="another-run")
    add("ML1_model", ml_customer, 7, "escalated", "closed")
    if (year, month) == (2022, 4):
        add("W2_rapid_movement", 6, 8, "pending_l1", "open", truth=False)
    return rows


TXN_SCHEMA = (
    "uetr STRING, originator_id BIGINT, beneficiary_id BIGINT, txn_timestamp TIMESTAMP, "
    "txn_amount DOUBLE, txn_currency STRING, txn_amount_usd DOUBLE"
)
ALERT_SCHEMA = (
    "alert_id STRING, rule_id STRING, entity_id BIGINT, is_customer BOOLEAN, "
    "alert_ts TIMESTAMP, disposition STRING, queue_status STRING, simulated_truth BOOLEAN, "
    "analyst_correct BOOLEAN, qa_disposition STRING, qa_disagrees BOOLEAN, "
    "base_run_id STRING, cycle INT"
)


def _tag(spark, tag, tables):
    for table in tables:
        spark.sql(f"ALTER TABLE lakehouse.{table} CREATE OR REPLACE TAG {tag}")


def _rows(df):
    return sorted((tuple(r) for r in df.collect()), key=repr)


def _plan(df):
    return df._jdf.queryExecution().optimizedPlan().toString()


def _check(spark, warehouse):
    import aml_features as af
    import loop_common
    import loop_features
    import loop_train
    from pyspark.sql import functions as F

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

    # -- the features: the same rows as the fidelity gate's silver adapter -------
    spark.createDataFrame(
        [(f"IBAN{c}", c) for c in range(1, 41)], "iban STRING, holder_entity_id BIGINT"
    ).writeTo("lakehouse.silver.accounts").create()
    account_path = f"{warehouse}/account.parquet"
    spark.table("lakehouse.silver.accounts").write.parquet(account_path)
    gate_txns, gate_ents, _ = af.silver_frames(
        spark,
        catalog="lakehouse",
        txns_table="silver.transactions",
        entities_table="silver.entities",
        accounts_table="silver.accounts",
        account_path=account_path,
    )
    mine_txns, mine_ents = loop_features.silver_projection(
        spark.table("lakehouse.silver.transactions"), spark.table("lakehouse.silver.entities")
    )
    assert mine_txns.columns == gate_txns.columns and mine_ents.columns == gate_ents.columns
    assert _rows(mine_txns) == _rows(gate_txns) and _rows(mine_ents) == _rows(gate_ents)

    os.environ.update({"LB_ICEBERG_CATALOG": "lakehouse", "LB_LOOP_RUN_ID": RUN})
    months = ["2022-03", "2022-04"]
    mine = loop_features.feature_frame(
        spark, months, first_month="2021-01", newest_month="2022-05", tag=None
    )
    assert mine.columns == ["entity_id", "month", *loop_features.feature_names()]
    windows = af.MonthWindows(2021, 1, 17, loop_features.unit_of_scoring())
    gate = af.entity_features(gate_txns, gate_ents, windows).where("month in (14, 15)")

    def keyed(df, month_of):
        """{(customer, month index): features} with nulls and NaNs as -1.0."""
        out = {}
        for r in df.collect():
            row = r.asDict()
            entity = row["entity_id"] if "entity_id" in row else row["key"]
            out[(entity, month_of(row["month"]))] = {
                n: -1.0 if row[n] is None or row[n] != row[n] else float(row[n])
                for n in loop_features.feature_names()
            }
        return out

    got = keyed(
        mine, lambda m: loop_features.month_number(m) - loop_features.month_number("2021-01")
    )
    want = keyed(gate, lambda m: m)
    assert got.keys() == want.keys() and len(got) == 80, (len(got), len(want))
    for key, values in want.items():
        assert got[key] == pytest.approx(values), key

    # -- iteration 2: the first challenger, promoted with nothing in production ----
    run_dir = f"file://{warehouse}/_ml_loop/runs/{RUN}/"
    base = {
        "LB_LOOP_RUN_DIR": run_dir,
        "LB_LOOP_CONFIG_JSON": json.dumps({"seed": 7, "model": {"train_max_rows": 20_000_000}}),
    }
    tag2, tag3 = loop_common.tag_name(2, RUN), loop_common.tag_name(3, RUN)
    _tag(spark, tag2, pipeline)
    env2 = {**base, "LB_LOOP_ITERATION": "2", "LB_LOOP_PERIODS_JSON": json.dumps(PERIODS[:2])}

    # The labels are built from the allowed columns only: the dispositions
    # carry the truth columns, and the plan of the frame the model learns from
    # reads none of them. Allowing one is refused.
    assert set(TRUTH) <= set(spark.table("lakehouse.gold.alert_dispositions").columns)
    os.environ.update(base)
    os.environ["LB_LOOP_ITERATION"] = "2"
    alerts = loop_train.analyst_alerts(spark, tag2)
    units = loop_train.unit_frame(
        loop_features.feature_frame(
            spark, months, first_month="2021-01", newest_month="2022-05", tag=tag2
        ),
        loop_train.month_labels(alerts),
    )
    plan = _plan(units)
    assert not [c for c in TRUTH if re.search(rf"\b{c}#\d+", plan)], plan
    saved = loop_train.LABEL_COLUMNS
    loop_train.LABEL_COLUMNS = (*saved, "simulated_truth")
    try:
        loop_train.analyst_alerts(spark, tag2)
    except loop_common.LoopContractError as e:
        assert "truth column read" in str(e), e
    else:
        raise AssertionError("a truth column was allowed into the labels")
    finally:
        loop_train.LABEL_COLUMNS = saved

    out = _run(loop_train, env2)
    [event] = loop_record.parse_loop_lines(out, strict=True)
    pointer_file = f"{warehouse}/_ml_loop/runs/{RUN}/model/production.json"
    # Month 14 trains (forty units, ten escalated), month 15 evaluates (customer
    # 6's unreviewed alert is censored; another run's and a non-customer's
    # escalations are not counted).
    assert event["event"] == "decision" and (event["stage"], event["k"]) == ("train", 2)
    assert (event["units"], event["positives"], event["censored_units"]) == (79, 20, 1)
    assert (event["train_rows"], event["sample_fraction"]) == (40, 1.0)
    assert (event["eval_units"], event["eval_positives"]) == (39, 10)
    assert event["ml_only_escalations"] == 2
    # Fewer months than the window: the one scorable month before the evaluated one.
    want_train, want_evaluate, _ = loop_features.plan_months(PERIODS[:2], 2, 14)
    assert (event["train_months"], event["evaluate_month"]) == (want_train, want_evaluate)
    assert (want_train, want_evaluate) == (["2022-03"], "2022-04")
    assert event["promoted"] is True and event["reason"] == "no production model"
    assert event["ap_production"] is None and event["ap_challenger"] >= 0.9
    assert event["version_in_production"] == "v2"
    assert json.load(open(pointer_file)) == {
        "model_version": "v2",
        "path": f"{run_dir}model/v2/",
        "trained_iteration": 2,
    }
    assert os.path.isdir(f"{warehouse}/_ml_loop/runs/{RUN}/model/v2/stages")

    # -- iteration 3: judged against the model in production ------------------------
    spark.createDataFrame(_txn_rows(2022, 5), TXN_SCHEMA).writeTo(
        "lakehouse.silver.transactions"
    ).append()
    spark.createDataFrame(_alert_rows(2022, 5, 37), ALERT_SCHEMA).writeTo(
        "lakehouse.gold.alert_dispositions"
    ).append()
    _tag(spark, tag3, pipeline)

    # -- the windows reach only the months wanted ------------------------------------
    # Over an eighteen-month corpus, the features of one late month, and of a
    # few contiguous ones, are exactly what the windows over the whole corpus
    # give those months.
    all_txns, all_ents = loop_features.silver_projection(
        spark.table("lakehouse.silver.transactions"), spark.table("lakehouse.silver.entities")
    )
    whole = af.entity_features(
        all_txns, all_ents, af.MonthWindows(2021, 1, 18, loop_features.unit_of_scoring())
    )

    def index_of(label):
        return loop_features.month_number(label) - loop_features.month_number("2021-01")

    for subset in (["2022-05"], ["2022-04", "2022-05"], ["2022-03", "2022-04", "2022-05"]):
        bounded = loop_features.feature_frame(
            spark, subset, first_month="2021-01", newest_month="2022-06", tag=None
        )
        got = keyed(bounded, index_of)
        want = keyed(whole.where(F.col("month").isin([index_of(m) for m in subset])), lambda m: m)
        assert got and got.keys() == want.keys(), (subset, len(got), len(want))
        assert got == want, subset
    for months, newest in ((["2022-02"], "2022-06"), (["2022-06"], "2022-06")):
        try:
            loop_features.feature_frame(
                spark, months, first_month="2021-01", newest_month=newest, tag=None
            )
        except loop_common.LoopContractError as e:
            assert months[0] in str(e), e
        else:
            raise AssertionError(f"{months} was not refused")

    env3 = {**base, "LB_LOOP_ITERATION": "3", "LB_LOOP_PERIODS_JSON": json.dumps(PERIODS)}
    [event] = loop_record.parse_loop_lines(_run(loop_train, env3), strict=True)
    assert (event["units"], event["positives"], event["censored_units"]) == (119, 30, 1)
    assert (event["train_rows"], event["eval_units"], event["eval_positives"]) == (79, 40, 10)
    want_train, want_evaluate, _ = loop_features.plan_months(PERIODS, 3, 14)
    assert (event["train_months"], event["evaluate_month"]) == (want_train, want_evaluate)
    assert (want_train, want_evaluate) == (["2022-03", "2022-04"], "2022-05")
    assert event["ml_only_escalations"] == 3
    assert event["ap_production"] is not None and event["ap_challenger"] is not None
    gained = round((event["ap_challenger"] - event["ap_production"]) * 1000)
    assert event["promoted"] is (gained >= 10), event
    pointer = json.load(open(pointer_file))
    assert (
        pointer["model_version"]
        == event["version_in_production"]
        == ("v3" if event["promoted"] else "v2")
    )
    # Every challenger is saved, promoted or not.
    assert os.path.isdir(f"{warehouse}/_ml_loop/runs/{RUN}/model/v3/stages")

    # -- the iterations that learn nothing --------------------------------------------
    # A slice that stays inside one month completes none: the app skips.
    stalled = [PERIODS[0], {**PERIODS[1], "max_ts": "2022-04-20T10:00:00"}]
    [event] = loop_record.parse_loop_lines(
        _run(loop_train, {**env2, "LB_LOOP_PERIODS_JSON": json.dumps(stalled)}), strict=True
    )
    assert event == {
        "event": "skip",
        "stage": "train",
        "k": 2,
        "reason": "no new complete month",
        "train_months": [],
        "evaluate_month": None,
    }

    # No analyst has escalated anything yet: an unknown decision, production kept,
    # nothing trained and nothing written. Not a failure.
    spark.sql(
        "CREATE TABLE lakehouse.gold.no_escalations USING iceberg AS "
        "SELECT * FROM lakehouse.gold.alert_dispositions WHERE disposition <> 'escalated'"
    )
    _tag(spark, tag2, ["gold.no_escalations"])
    fresh = f"file://{warehouse}/_ml_loop/runs/fresh/"
    [event] = loop_record.parse_loop_lines(
        _run(
            loop_train,
            {
                **env2,
                "LB_LOOP_RUN_DIR": fresh,
                "LB_FINANCIAL_GOLD_ALERT_DISPOSITIONS": "gold.no_escalations",
            },
        ),
        strict=True,
    )
    assert event["event"] == "decision" and event["promoted"] is False
    assert event["reason"].startswith("unknown: no escalations yet")
    assert (event["positives"], event["train_rows"]) == (0, 0)
    assert event["version_in_production"] is None and event["ap_challenger"] is None
    assert not os.path.exists(f"{warehouse}/_ml_loop/runs/fresh/model")

    # -- the pointer is replaced through the Hadoop file system -------------------------
    store = loop_train.HadoopStore(spark)
    newest = {"model_version": "v9", "path": f"{run_dir}model/v9/", "trained_iteration": 9}
    loop_train.rewrite_pointer(store, run_dir, newest)
    assert loop_train.read_pointer(store, run_dir) == newest
    assert json.load(open(pointer_file)) == newest
    assert ".tmp" not in "".join(os.listdir(f"{warehouse}/_ml_loop/runs/{RUN}/model"))


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <warehouse> <jars>), which puts the
    # scripts on PYTHONPATH.
    _spark = _session(sys.argv[1], sys.argv[2])
    try:
        _check(_spark, sys.argv[1])
    finally:
        _spark.stop()
    print("CHECK OK")
