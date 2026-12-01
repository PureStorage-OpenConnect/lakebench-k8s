"""Executed against a local Iceberg catalog: the model alerts gold-finalize
writes in a loop run (loop_alerts.py), and what the operations layer does with
them across two iterations.

One fresh interpreter (its own JVM) runs both parts.

The first part drives ``write_ml_alerts`` on a hand-built month of payments:
the alert frame has the gold.alerts columns in the table's order, only
customers with a payment in the month and no rule alert in it are alerted, the
count is the share of the month's rule alerts, ties in score are broken by the
hash and not by chance, an earlier iteration's months are derived again, the
detection status says the rule ran, and with the scores variable unset
gold-finalize changes nothing: no model row, no status row, the same alert set.

The second part runs the operations layer over two iterations whose rule
alerts differ: a model alert whose customer a rule now alerts is carried as
withdrawn and keeps its decision, a newly eligible one is dated on the current
as-of date, and the history stays stable.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import json
import os
import sys
from datetime import date, datetime

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")

SCORE_SCHEMA = (
    "run_id STRING, iteration INT, entity_id BIGINT, month STRING, score DOUBLE, "
    "model_version STRING"
)
SEED = 7


def test_loop_ml_alerts_end_to_end(tmp_path, spark_subprocess, spark_jars):
    """Fresh interpreter: a JVM with its own static Spark conf. The scripts
    directory is on PYTHONPATH, so executor workers can import tm_operations."""
    proc = spark_subprocess(__file__, tmp_path, spark_jars.classpath, timeout=1800)
    assert "CHECK OK" in proc.stdout


def _cfg(share):
    return {"seed": SEED, "ml_alerts": {"share_of_rule_alerts": share}}


def _scores(spark, rows):
    """Append (run, iteration, customer, month, score) rows to the scores table."""
    spark.createDataFrame(
        [(run, it, e, month, s, "v2") for run, it, e, month, s in rows], SCORE_SCHEMA
    ).writeTo("lakehouse.loops.ml_scores").append()


def _rule_alerts(spark, run, month_start, entities, rule="W2_structuring"):
    """One rule alert per entity, in the middle of the month."""
    ts = month_start.replace(day=15, hour=12)
    rows = [
        (
            f"{run}-{rule}-{e}-{month_start:%Y%m}",
            rule,
            "1",
            "rule",
            "1",
            e,
            [f"x{e}"],
            [e],
            ts,
            0.5,
            "HIGH",
            "new",
            None,
            "t",
            run,
            None,
            None,
            ts,
            ["X_CODE"],
        )
        for e in entities
    ]
    spark.createDataFrame(rows, spark.table("lakehouse.gold.alerts").schema).writeTo(
        "lakehouse.gold.alerts"
    ).append()


def _ml(spark, run):
    return {
        (r["entity_id"], r["alert_ts"].strftime("%Y-%m")): r
        for r in spark.table("lakehouse.gold.alerts")
        .where(f"rule_id = 'ML1_model' AND run_id = '{run}'")
        .collect()
    }


def _check_alerts(spark):
    import common
    import detection_rules
    import gold_finalize_financial as gf
    import loop_alerts as la
    import loop_ml_detect as detect

    for ns in ("gold", "loops"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{ns}")
    for ddl in (gf.DDL_ALERTS, gf.DDL_STATUS):
        spark.sql(ddl)
    spark.sql(detect.DDL_TEMPLATE.format(table="lakehouse.loops.ml_scores"))
    spark.sql("DELETE FROM lakehouse.gold.alerts WHERE true")

    # -- the frame: the gold.alerts columns, in the table's order and types ------
    frame = la.alert_frame(
        spark.createDataFrame(
            [(0.5, "v2", 1, datetime(2022, 3, 1), ["u1"])],
            "score double, model_version string, entity_id bigint, alert_ts timestamp, "
            "related array<string>",
        ),
        "run-x",
    )
    names = [n for n, _, _ in detection_rules.ALERT_COLUMNS]
    assert frame.columns == names
    assert [f.dataType.simpleString() for f in frame.schema.fields] == [
        t.lower().replace(" ", "") for _, t, _ in detection_rules.ALERT_COLUMNS
    ]
    assert spark.table("lakehouse.gold.alerts").columns == names

    # -- the fixture: forty payments over two months --------------------------------
    # March: customers 1 to 6 pay twice. April: customers 1 to 5 and 8 pay twice.
    # Customer 7 never pays; customer 8 first pays in April.
    payments = []
    for c in range(1, 7):
        payments += [
            (f"m1-c{c}-a", c, datetime(2022, 3, 5, 10 + c)),
            (f"m1-c{c}-b", c, datetime(2022, 3, 20, 10)),
        ]
    for c in (1, 2, 3, 4, 5, 8):
        payments += [
            (f"m2-c{c}-a", c, datetime(2022, 4, 7, 9)),
            (f"m2-c{c}-b", c, datetime(2022, 4, 25, 17)),
        ]
    txns = spark.createDataFrame(
        payments, "uetr string, originator_id bigint, txn_timestamp timestamp"
    )

    # March scores: customer 1 is rule-alerted, 7 and 8 have no March payment,
    # and 3 and 4 tie for the second place among the five that qualify.
    march = [(1, 0.9), (2, 0.8), (3, 0.7), (4, 0.7), (5, 0.6), (6, 0.5), (7, 0.99), (8, 0.95)]
    _scores(spark, [("run-m", 3, e, "2022-03", s) for e, s in march])
    # Another run's score and an iteration past the current one must not count.
    _scores(spark, [("run-other", 3, 6, "2022-03", 0.999), ("run-m", 5, 6, "2022-06", 0.999)])
    mar1 = datetime(2022, 3, 1)
    apr1 = datetime(2022, 4, 1)
    # Thirty rule alerts in March with a share of 0.05: one and a half, so two.
    _rule_alerts(spark, "run-m-c3", mar1, [1, *range(101, 116)])
    _rule_alerts(spark, "run-m-c3", mar1, range(116, 130), rule="W3_round_tripping")
    gf._write_detection_status(
        spark,
        [
            ("W2_structuring", "ran", None, "micro_structuring", 16),
            ("W3_round_tripping", "ran", None, "cycle", 14),
        ],
        "run-m-c3",
    )

    def alert_set(run):
        return common.alert_set_fingerprint(
            spark.table("lakehouse.gold.alerts").where(f"run_id = '{run}'")
        )

    def status_rows(run):
        return {
            r["rule_id"]: r
            for r in spark.table("lakehouse.gold.detection_status")
            .where(f"run_id = '{run}'")
            .collect()
        }

    # Unset: nothing is written and the alert set is the one the rules made.
    os.environ.pop("LB_LOOP_ML_ALERTS", None)
    before = alert_set("run-m-c3")
    gf.RUN_ID = "run-m-c3"
    gf._write_loop_ml_alerts(spark, txns)
    assert alert_set("run-m-c3") == before
    assert "ML1_model" not in before["by_rule"]
    assert spark.table("lakehouse.gold.alerts").where("rule_id = 'ML1_model'").count() == 0
    assert set(status_rows("run-m-c3")) == {"W2_structuring", "W3_round_tripping"}

    # -- iteration 3: March only ----------------------------------------------------
    written = []
    real_write = gf._write_rule_alerts

    def spy(sp, alerts, rule_id, count, spans=None):
        written.append((rule_id, count))
        return real_write(sp, alerts, rule_id, count, spans)

    la.write_ml_alerts(
        spark,
        txns,
        "loops.ml_scores",
        "run-m-c3",
        "run-m",
        3,
        _cfg(0.05),
        write_fn=spy,
    )
    assert written == [("ML1_model", 2)]
    got = _ml(spark, "run-m-c3")
    # Customer 2 leads; the tie for the other place goes to the lower hash of
    # (seed, customer, month), whichever of 3 and 4 that is. Customers 1 (rule
    # alerted), 7 and 8 (no March payment) and the other run's 6 are not chosen.
    hashes = {
        c: spark.sql(f"SELECT xxhash64({SEED}, CAST({c} AS BIGINT), '2022-03') AS h").first()["h"]
        for c in (3, 4)
    }
    winner = min(hashes, key=hashes.get)
    assert sorted(got) == sorted([(2, "2022-03"), (winner, "2022-03")])

    ml = got[(2, "2022-03")]
    assert ml["rule_id"] == "ML1_model" and ml["run_id"] == "run-m-c3"
    assert ml["rule_version"] == detection_rules.RULE_VERSION
    assert (ml["model_id"], ml["model_version"]) == ("lb-loop-gbt", "v2")
    assert (ml["alert_type"], ml["priority"], ml["status"]) == ("ml_score", "MEDIUM", "OPEN")
    assert ml["reason_codes"] == ["ML_SCORE"]
    assert ml["narrative"] == "ML model score in the top share of unalerted customers"
    assert ml["evidence"] == {"rule": "ML1_model", "model_version": "v2", "score": "0.8"}
    assert ml["alert_score"] == 0.8
    assert ml["disposition"] is None and ml["related_entity_ids"] is None
    assert ml["alert_id"] and ml["detected_ts"] is not None
    # The customer's March payments in time order, and the last one's time.
    assert ml["related_txn_ids"] == ["m1-c2-a", "m1-c2-b"]
    assert ml["alert_ts"] == datetime(2022, 3, 20, 10)

    # The status row says the rule ran, beside the rules' own, for the same run.
    status = status_rows("run-m-c3")
    assert set(status) == {"W2_structuring", "W3_round_tripping", "ML1_model"}
    assert (status["ML1_model"]["status"], status["ML1_model"]["alert_count"]) == ("ran", 2)
    assert status["ML1_model"]["target_typology"] is None

    # The alert set gains the model's rule and nothing else moves; asking again
    # for the same alerts gives the same set whatever ids and times they get.
    after = alert_set("run-m-c3")
    assert after["by_rule"]["ML1_model"]["rows"] == 2
    assert {r: v for r, v in after["by_rule"].items() if r != "ML1_model"} == before["by_rule"]
    la.write_ml_alerts(
        spark, txns, "loops.ml_scores", "run-m-c3", "run-m", 3, _cfg(0.05), write_fn=real_write
    )
    assert alert_set("run-m-c3") == after

    # -- iteration 4: April is added, March is derived again ------------------------
    # The rules re-detect everything under the new run id, other runs' alerts go,
    # and the model's April scores arrive.
    spark.sql("DELETE FROM lakehouse.gold.alerts WHERE run_id <> 'run-m-c4'")
    _rule_alerts(spark, "run-m-c4", mar1, [1, *range(101, 116)])
    _rule_alerts(spark, "run-m-c4", mar1, range(116, 130), rule="W3_round_tripping")
    # Forty rule alerts in April: two.
    _rule_alerts(spark, "run-m-c4", apr1, range(201, 241), rule="W4_risk_propagation")
    april = [(1, 0.55), (2, 0.95), (3, 0.3), (4, 0.85), (5, 0.2), (8, 0.75)]
    _scores(spark, [("run-m", 4, e, "2022-04", s) for e, s in april])
    gf._write_detection_status(spark, [("W2_structuring", "ran", None, "x", 16)], "run-m-c4")
    os.environ.update(
        {
            "LB_LOOP_ML_ALERTS": "loops.ml_scores",
            "LB_LOOP_RUN_ID": "run-m",
            "LB_LOOP_ITERATION": "4",
            "LB_LOOP_CONFIG_JSON": json.dumps(_cfg(0.05)),
        }
    )
    gf.RUN_ID = "run-m-c4"
    try:
        gf._write_loop_ml_alerts(spark, txns)
    finally:
        for key in (
            "LB_LOOP_ML_ALERTS",
            "LB_LOOP_RUN_ID",
            "LB_LOOP_ITERATION",
            "LB_LOOP_CONFIG_JSON",
        ):
            os.environ.pop(key, None)
    got = _ml(spark, "run-m-c4")
    # March's two persist (the rules' delete of other runs' rows did not take
    # them), April adds the two best of the six scored, none of which a rule
    # alerted in April.
    assert sorted(got) == sorted(
        [(2, "2022-03"), (winner, "2022-03"), (2, "2022-04"), (4, "2022-04")]
    )
    assert got[(4, "2022-04")]["related_txn_ids"] == ["m2-c4-a", "m2-c4-b"]
    assert got[(4, "2022-04")]["alert_ts"] == datetime(2022, 4, 25, 17)
    assert spark.table("lakehouse.gold.alerts").where("run_id = 'run-m-c3'").count() == 0
    assert alert_set("run-m-c4")["by_rule"]["ML1_model"]["rows"] == 4
    assert status_rows("run-m-c4")["ML1_model"]["alert_count"] == 4
    k4_keys = sorted(got)

    # -- a share of zero scores and alerts nothing ---------------------------------
    la.write_ml_alerts(
        spark, txns, "loops.ml_scores", "run-m-c4", "run-m", 4, _cfg(0), write_fn=real_write
    )
    assert _ml(spark, "run-m-c4") == {}

    # -- an alert carries at most RELATED_LIMIT payments ----------------------------
    saved = la.RELATED_LIMIT
    la.RELATED_LIMIT = 1
    try:
        rows = la.month_alerts(
            spark,
            txns,
            spark.table("lakehouse.loops.ml_scores").where(
                "run_id = 'run-m' AND iteration = 4 AND entity_id = 2"
            ),
            spark.createDataFrame([], "entity_id bigint"),
            "2022-04",
            1,
            SEED,
            "run-m-c4",
        ).collect()
    finally:
        la.RELATED_LIMIT = saved
    assert [r["related_txn_ids"] for r in rows] == [["m2-c2-a"]]
    assert rows[0]["alert_ts"] == datetime(2022, 4, 25, 17)

    # -- an iteration that scored nothing new keeps the earlier months' alerts ----
    # Iteration 5 has no scores of its own. The rules' delete of other runs'
    # rows took iteration 4's alerts, and they come back for the same customers.
    spark.sql("DELETE FROM lakehouse.gold.alerts WHERE run_id <> 'run-m-c5'")
    _rule_alerts(spark, "run-m-c5", mar1, [1, *range(101, 116)])
    _rule_alerts(spark, "run-m-c5", mar1, range(116, 130), rule="W3_round_tripping")
    _rule_alerts(spark, "run-m-c5", apr1, range(201, 241), rule="W4_risk_propagation")
    gf._write_detection_status(spark, [("W2_structuring", "ran", None, "x", 16)], "run-m-c5")
    la.write_ml_alerts(
        spark, txns, "loops.ml_scores", "run-m-c5", "run-m", 5, _cfg(0.05), write_fn=real_write
    )
    assert sorted(_ml(spark, "run-m-c5")) == k4_keys
    assert status_rows("run-m-c5")["ML1_model"]["alert_count"] == 4

    # -- a month scored by two iterations is alerted once, from the newer ----------
    _scores(spark, [("run-m", 5, e, "2022-03", s) for e, s in march])
    la.write_ml_alerts(
        spark, txns, "loops.ml_scores", "run-m-c5", "run-m", 5, _cfg(0.05), write_fn=real_write
    )
    assert sorted(_ml(spark, "run-m-c5")) == k4_keys
    ml_rows = spark.table("lakehouse.gold.alerts").where("rule_id = 'ML1_model'")
    assert ml_rows.where("run_id = 'run-m-c5'").count() == 4

    # -- no scores for the run, or no scores table: no model alerts, status ran 0 ---
    for scores_table, base in (("loops.ml_scores", "run-none"), ("loops.no_such_table", "run-m")):
        la.write_ml_alerts(
            spark, txns, scores_table, "run-m-c5", base, 5, _cfg(0.05), write_fn=real_write
        )
        assert _ml(spark, "run-m-c5") == {}
        counts = [
            r["alert_count"]
            for r in spark.table("lakehouse.gold.detection_status")
            .where("run_id = 'run-m-c5' AND rule_id = 'ML1_model'")
            .collect()
        ]
        assert 0 in counts


def _check_history(spark):
    """Two iterations whose rule alerts differ, through the operations layer.

    Iteration 1: a rule alerts customer 3 in March, so customer 1, scored for
    March and with March payments, gets a model alert. Iteration 2: a rule now
    alerts customer 1 in March, so the model alert is no longer due, and the
    month of May, scored by iteration 2, gives customer 2 one."""
    import gold_finalize_financial as gf
    import loop_alerts as la
    import loop_ml_detect as detect
    import tm_operations as tm
    from test_tm_operations_spark import PARAMS, _alerts, _setup

    txns, n_rows = _setup(spark)
    spark.sql("DELETE FROM lakehouse.gold.alerts WHERE true")
    spark.sql(detect.DDL_TEMPLATE.format(table="lakehouse.loops.ml_scores"))
    spark.createDataFrame(
        [
            ("run-ml", 1, 1, "2024-03", 0.9, "v2"),
            ("run-ml", 2, 2, "2024-05", 0.8, "v2"),
        ],
        SCORE_SCHEMA,
    ).writeTo("lakehouse.loops.ml_scores").append()

    def cycle(run, k, specs):
        _alerts(spark, run, specs)
        la.write_ml_alerts(
            spark,
            txns,
            "loops.ml_scores",
            run,
            "run-ml",
            k,
            _cfg(0.5),
            write_fn=gf._write_rule_alerts,
        )
        inv = tm.run_tm_operations(spark, txns, run, params=PARAMS, source_rows_fn=lambda s: n_rows)
        return {name: status for name, status, _ in inv}

    def dispositions():
        return {
            (r["rule_id"], r["entity_id"]): r
            for r in spark.table("lakehouse.gold.alert_dispositions").collect()
            if r["rule_id"] == "ML1_model"
        }

    # Iteration 1: one rule alert in March (customer 3), so one model alert: for
    # customer 1, the only scored customer, whose March payments are the alert's.
    st = cycle(
        "run-ml-c1",
        1,
        [("mar-c1", "W4_risk_propagation", 3, (2024, 3, 10), ["u26"])],
    )
    assert "fail" not in st.values(), st
    assert "history_stable" not in st  # the first cycle has nothing to compare
    first = dispositions()
    assert set(first) == {("ML1_model", 1)}, first
    one = first[("ML1_model", 1)]
    assert one["first_seen_cycle"] == 1 and one["in_current_detection"] is True
    assert str(one["alert_ts"]) == "2024-03-31 00:00:00"

    # Iteration 2: a rule alerts customer 1 in March, and customer 3 no longer,
    # so customer 1 is not eligible; May is scored now and a rule alerts customer
    # 3 in it, so customer 2 gets the model alert.
    st = cycle(
        "run-ml-c2",
        2,
        [
            ("mar-c2", "W2_structuring", 1, (2024, 3, 12), ["u13"]),
            ("may-c2", "W4_risk_propagation", 3, (2024, 5, 10), ["u26"]),
        ],
    )
    assert "fail" not in st.values(), st
    assert st["history_stable"] == "pass", st
    second = dispositions()
    assert set(second) == {("ML1_model", 1), ("ML1_model", 2)}, second
    # Withdrawn, carried as it was decided.
    old = second[("ML1_model", 1)]
    assert old["in_current_detection"] is False and old["first_seen_cycle"] == 1
    assert old["alert_key"] == one["alert_key"]
    assert old["disposition"] == one["disposition"]
    # Newly eligible, dated on the current as-of date, not on the month it is for.
    new = second[("ML1_model", 2)]
    assert new["in_current_detection"] is True and new["first_seen_cycle"] == 2
    assert new["generated_date"] == date(2025, 1, 1)


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <warehouse> <jars>), which puts the
    # scripts on PYTHONPATH.
    from test_tm_operations_spark import _session

    # A path-based (hadoop) catalog places tables itself, like Polaris.
    os.environ["LB_CATALOG_TYPE"] = "polaris"
    os.environ["LB_TEST_WAREHOUSE"] = sys.argv[1]
    os.environ["LB_BRONZE_URI"] = f"file://{sys.argv[1]}/raw/"
    os.environ["LB_ICEBERG_CATALOG"] = "lakehouse"
    _spark = _session(sys.argv[1], sys.argv[2])
    try:
        _check_alerts(_spark)
        _check_history(_spark)
    finally:
        _spark.stop()
    print("CHECK OK")
