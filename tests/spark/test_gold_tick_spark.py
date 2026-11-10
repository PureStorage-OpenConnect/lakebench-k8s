"""Executed against a local Iceberg catalog: one continuous gold tick
(gold_refresh_financial.run_tick) over a pinned silver snapshot.

- The tick's alerts are the batch result on the same silver, rule by rule
  (same content: rule_id, entity_id, sorted related_txn_ids).
- A tick over unchanged silver rewrites the same content and measures no new
  alert (idempotent), and a tick after new evidence measures only the new
  alerts.
- The pinned frame does not move when silver takes an append mid-tick.
- The tick logs a phase breakdown the collector parses, with one phase per
  rule, in the continuous rule order.
- Every rule's status is 'ran' (scoring reads the status), an alert keeps
  the detected_ts of the tick that first wrote its content, and the last
  tick equals the batch result.
- Time to detect counts exactly the new alerts, also on the tick after one
  that failed (its baseline carried).

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import sys

import pytest

pytest.importorskip("pyspark")

pytestmark = [pytest.mark.requires_jars("iceberg"), pytest.mark.slow]


def test_gold_tick_matches_batch_and_is_idempotent(tmp_path, spark_subprocess, spark_jars):
    """Runs in a fresh interpreter: a JVM with its own static Spark conf
    (catalogs, extensions), apart from the other Spark tests in this
    process."""
    proc = spark_subprocess(
        __file__,
        tmp_path,
        spark_jars.classpath,
        env={"LB_TM_ENABLED": "false", "LB_RUN_ID": "run-tick"},
        timeout=900,
    )
    assert "CHECK OK" in proc.stdout


def _session(warehouse, jars):
    """*jars*: the comma-separated test jar classpath."""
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


_TXN_COLS = (
    "uetr string, originator_id bigint, beneficiary_id bigint, txn_timestamp timestamp, "
    "txn_amount decimal(18,2), txn_currency string, txn_amount_usd decimal(18,2), "
    "rptd_beneficiary_name string, ingest_ts timestamp, _stream_id string, _batch_id bigint"
)

# Payees on the corpus watchlist (W5 sanctions, W6 PEP); every other payee
# has a name no entry matches.
LISTED = {70: "IVAN PETROV SMIRNOV", 71: "MARIA LOPEZ GARCIA"}
# Every party has an entity row, as silver gives it; these are customers.
_CUSTOMERS = {1, 2, 10, 11, 12, 40, 41, 42, 43, 44, 50, 51, 52}
_OTHER_PARTIES = {3, 9, 30, 60, 61, 62, *LISTED}


def _write_watchlist(spark, path):
    from datetime import date

    d = date(2023, 12, 1)
    spark.createDataFrame(
        [
            ("sanctions", "S-1", 1, d, d, None, LISTED[70], []),
            ("pep", "P-1", 1, d, d, None, LISTED[71], []),
        ],
        "list_type string, list_id string, list_version int, version_published_date date, "
        "listed_date date, country string, name string, aliases array<string>",
    ).write.mode("overwrite").parquet(path)


def _rows(tick):
    """Silver rows (uetr, from, to, hours after t0, usd) and the tick whose
    append brings them. Tick 1 holds a structuring burst (W2), a pass-through
    (W4), a round trip (W3), a layering chain (W17) and payments to a sanctioned
    (W5) and a PEP (W6) payee; tick 2 adds a second
    pass-through and a fourth in-band payment to the burst."""
    t1 = [
        ("s1", 1, 9, 1, 9500),
        ("s2", 1, 9, 2, 9400),
        ("s3", 1, 9, 3, 9300),
        ("p1", 30, 2, 5, 1000),
        ("p2", 2, 3, 7, 950),
        ("c1", 10, 11, 10, 500),
        ("c2", 11, 12, 20, 480),
        ("c3", 12, 10, 30, 460),
        ("l1", 40, 41, 10, 2000),
        ("l2", 41, 42, 20, 1900),
        ("l3", 42, 43, 30, 1800),
        ("l4", 43, 44, 40, 1700),
        ("w1", 1, 70, 50, 2000),
        ("w2", 2, 71, 51, 2000),
    ]
    t2 = [
        ("s4", 1, 9, 4, 9200),
        ("q1", 50, 51, 100, 3000),
        ("q2", 51, 52, 101, 2900),
    ]
    # Later: a pass-through on a new day (W4, a new week).
    t3 = [("r1", 60, 61, 200, 1234), ("r2", 61, 62, 202, 1200)]
    return {1: t1, 2: t2}.get(tick, t3)


def _append(spark, tick, ingest_epoch):
    from datetime import datetime, timedelta, timezone
    from decimal import Decimal

    t0 = datetime(2024, 3, 1, tzinfo=timezone.utc)
    ing = datetime.fromtimestamp(ingest_epoch, tz=timezone.utc)
    df = spark.createDataFrame(
        [
            (
                u,
                a,
                b,
                t0 + timedelta(hours=h),
                Decimal(amt),
                "USD",
                Decimal(amt),
                LISTED.get(b, f"PARTY {b} TRADING"),
                ing,
                "s",
                tick,
            )
            for u, a, b, h, amt in _rows(tick)
        ],
        _TXN_COLS,
    )
    df.writeTo("lakehouse.silver.transactions").append()


def _content(spark, run_id):
    return sorted(
        (r["rule_id"], r["entity_id"], tuple(sorted(r["related_txn_ids"])))
        for r in spark.table("lakehouse.gold.alerts").where(f"run_id = '{run_id}'").collect()
    )


def _check(spark):
    import time

    import gold_finalize_financial as gf
    import gold_refresh_financial as g

    from lakebench.metrics.collector import MetricsCollector, parse_tick_timing

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.silver")
    spark.sql(f"CREATE TABLE lakehouse.silver.transactions ({_TXN_COLS}) USING iceberg")
    spark.sql(
        "CREATE TABLE lakehouse.silver.entities "
        "(entity_id BIGINT, is_customer BOOLEAN, country STRING) USING iceberg"
    )
    spark.sql(
        "INSERT INTO lakehouse.silver.entities VALUES "
        + ",".join(
            f"({e}, {'true' if e in _CUSTOMERS else 'false'}, 'US')"
            for e in sorted(_CUSTOMERS | _OTHER_PARTIES)
        )
    )
    import os

    warehouse = spark.conf.get("spark.sql.catalog.lakehouse.warehouse")
    watchlist = f"file://{warehouse}/watchlist.parquet"
    _write_watchlist(spark, watchlist)
    os.environ["LB_FINANCIAL_WATCHLIST_PATH"] = watchlist
    g._bootstrap_gold_tables(spark)

    lines = []
    real_log = g.log

    def capture(msg):
        lines.append(str(msg))
        real_log(msg)

    g.log = capture
    # The detection driver logs through its own module's log.
    gf.log = capture
    from incremental_detection import IncrementalDetection

    # As deployed: incremental detection state between ticks.
    state = g.TickState(
        time.time(),
        manifest_ready=True,
        incremental=IncrementalDetection(
            spark, f"file://{spark.conf.get('spark.sql.catalog.lakehouse.warehouse')}/_incremental"
        ),
    )
    now = time.time()
    _append(spark, 1, now - 100)

    # The pin: an append after the pin is not in the pinned frame.
    txns, sid, _versions, rows, tt = g._pin_silver(spark)
    assert sid is not None and rows == len(_rows(1)), (sid, rows)
    # AML-9 tick record: the snapshot's own metadata counts, read from the
    # real Iceberg summary (copy-on-write: no delete files) and its commit
    # time in UTC.
    assert tt["snapshot"] == sid and tt["count_source"] == "summary", tt
    assert tt["total_records"] == len(_rows(1)), tt
    assert tt["pos_deletes"] == 0 and tt["eq_deletes"] == 0, tt
    assert tt["committed_at"].endswith("Z") and tt["committed_at"][:2] == "20", tt
    want = spark.sql(
        "SELECT CAST(unix_micros(committed_at) AS BIGINT) AS us FROM "
        f"lakehouse.silver.transactions.snapshots WHERE snapshot_id = {sid}"
    ).collect()[0]["us"]
    from datetime import datetime as _dt

    got = _dt.strptime(tt["committed_at"], "%Y-%m-%dT%H:%M:%S.%fZ")
    assert round((got - _dt(1970, 1, 1)).total_seconds() * 1e6) == want, (tt, want)
    _cut, _position, newest = g.tick_position(txns, None)
    assert abs(newest / 1e6 - (now - 100)) < 1e-3, newest
    _append(spark, 2, now - 50)
    assert txns.count() == len(_rows(1))
    spark.sql("DELETE FROM lakehouse.silver.transactions WHERE ingest_ts > timestamp_seconds(0)")
    _append(spark, 1, now - 100)

    phases1 = g.run_tick(spark, state, 1)
    tick1 = _content(spark, "run-tick")
    rules1 = {c[0] for c in tick1}
    for rule in g.CONTINUOUS_RULES:
        assert rule in rules1, (rule, tick1)

    # Phase line: one phase per rule in the continuous order, and the parts
    # add up to the total.
    timing = [parse_tick_timing(ln) for ln in lines]
    timing = [t for t in timing if t is not None]
    assert len(timing) == 1, lines
    names = list(timing[0]["phases"])
    assert timing[0]["silver_rows"] == len(_rows(1))
    assert [n for n in names if n in g.CONTINUOUS_RULES] == list(g.CONTINUOUS_RULES)
    assert names[0] == "probe" and names[-1] == "total"
    # The baseline runs after every rule, so alerts never wait on it.
    assert names.index("baseline") > max(names.index(r) for r in g.CONTINUOUS_RULES)
    # Alerts are measured at their own rule's commit: every alert here has the
    # same arrival, so W4 (first) reads shorter than W3 (last), and the
    # pass-end histogram is logged for comparison with earlier runs.
    per_rule = [ln for ln in lines if "time to detect rule=W4_risk_propagation" in ln]
    pass_end = [ln for ln in lines if "time to detect at pass end" in ln]
    assert len(per_rule) == 1 and len(pass_end) == 1, lines
    g_first = MetricsCollector().parse_streaming_logs("\n".join(lines), "gold-refresh")
    by_rule = g_first.ttd_by_rule
    assert (
        by_rule["W4_risk_propagation"]["max_seconds"] < by_rule["W3_round_tripping"]["max_seconds"]
    ), by_rule
    assert g_first.ttd_pass_end_p50_seconds is not None
    parts = sum(v for k, v in phases1.items() if k != "total")
    assert abs(parts - phases1["total"]) < 0.5, phases1
    g_metrics = MetricsCollector().parse_streaming_logs("\n".join(lines), "gold-refresh")
    assert [t["cycle"] for t in g_metrics.tick_timings] == [1]
    # AML-6 tick record: pinned before detection, committed after it, then
    # completed, with the snapshots the tick read and wrote.
    from lakebench.metrics.tick_records import is_pin, parse_tick_records

    rec = parse_tick_records("\n".join(lines), "run-tick")["ticks"]
    assert [t["cycle"] for t in rec] == [1], lines
    assert rec[0]["completed"], rec
    for key in ("pinned_txns", "pinned_entities", "committed_alerts", "committed_status"):
        assert is_pin(rec[0][key]), (key, rec)
    assert rec[0]["pinned_txns"] == g._current_snapshot(spark, "lakehouse.silver.transactions")
    assert rec[0]["committed_alerts"] == g._current_snapshot(spark, "lakehouse.gold.alerts")
    # The tick's time-travel record names the snapshot detection read, with
    # its summary count (the rows re-appended after the DELETE above).
    tt1 = rec[0]["tt"]
    assert tt1["snapshot"] == rec[0]["pinned_txns"] and tt1["table"] == "silver.transactions"
    assert tt1["total_records"] == len(_rows(1)) and tt1["count_source"] == "summary", tt1
    # The tick records the alert-set fingerprint of its run's gold.alerts, so
    # the covered score reads it back instead of a second pass after the
    # window. It must equal alert_set_fingerprint of the committed table.
    from common import alert_set_fingerprint
    from pyspark.sql.functions import col as _col

    want_fp = alert_set_fingerprint(
        spark.table("lakehouse.gold.alerts").where(_col("run_id") == "run-tick")
    )
    got_fp = rec[0]["alert_set"]
    assert got_fp is not None, rec[0]
    assert got_fp["rows"] == want_fp["rows"] and got_fp["h"] == want_fp["h"], (got_fp, want_fp)
    assert got_fp["cols_sha"] == want_fp["cols_sha"], (got_fp, want_fp)
    order = [
        i
        for i, ln in enumerate(lines)
        for marker in ("Cycle 1: pinned", "Cycle 1: committed", "Cycle 1: completed")
        if ln.startswith(marker)
    ]
    assert len(order) == 3 and order == sorted(order), lines

    first_seen = {
        (r["rule_id"], r["entity_id"], tuple(sorted(r["related_txn_ids"]))): r["detected_ts"]
        for r in spark.table("lakehouse.gold.alerts").collect()
    }

    # Tick 2 over unchanged silver: same content, nothing new to measure, no
    # rule rewritten, and every rule's status is 'ran' (scoring reads it).
    lines.clear()
    snapshots = spark.sql("SELECT count(*) AS n FROM lakehouse.gold.alerts.snapshots").collect()
    g.run_tick(spark, state, 2)
    after = spark.sql("SELECT count(*) AS n FROM lakehouse.gold.alerts.snapshots").collect()
    # A rewrite commits a DELETE and an INSERT per rule.
    assert after[0]["n"] - snapshots[0]["n"] <= 1, (snapshots, after)
    assert _content(spark, "run-tick") == tick1
    ttd2 = [ln for ln in lines if "time to detect alerts=" in ln]
    assert len(ttd2) == 1 and "alerts=0 " in ttd2[0], ttd2
    status = {
        r["rule_id"]: r["status"] for r in spark.table("lakehouse.gold.detection_status").collect()
    }
    assert all(status[r] == "ran" for r in g.CONTINUOUS_RULES), status

    # Tick 3 after new evidence: only the new or changed alerts are measured.
    _append(spark, 2, time.time() - 30)
    lines.clear()
    g.run_tick(spark, state, 3)
    tick3 = _content(spark, "run-tick")
    new = set(tick3) - set(tick1)
    assert new, tick3
    ttd3 = [ln for ln in lines if "time to detect alerts=" in ln]
    assert len(ttd3) == 1 and f"alerts={len(new)} " in ttd3[0], (ttd3, new)
    # A region tick with the per-tick frame cache and a scoped time to
    # detect leaves nothing cached: a frame left behind is replanned by every
    # later write to gold.alerts, and fails it once its snapshot expires.
    assert any("per-tick frame cache:" in ln for ln in lines), lines
    assert spark._jsparkSession.sharedState().cacheManager().isEmpty(), "frames left cached"
    # Content written on tick 1 keeps tick 1's detected_ts.
    for r in spark.table("lakehouse.gold.alerts").collect():
        k = (r["rule_id"], r["entity_id"], tuple(sorted(r["related_txn_ids"])))
        if k in first_seen:
            assert r["detected_ts"] == first_seen[k], (k, r["detected_ts"], first_seen[k])

    # A failing baseline does not cost the tick its alerts or measurements,
    # but one that keeps failing still fails the tick: the days it did not
    # rewrite stay pending, so the next tick retries them with nothing new.
    real_baseline, real_max = g.build_baseline_dashboards, g.MAX_CONSECUTIVE_FAILURES

    def broken(*_a, **_k):
        raise RuntimeError("dashboards down")

    g.build_baseline_dashboards, g.MAX_CONSECUTIVE_FAILURES = broken, 2
    from incremental_detection import FULL

    state.baseline_cut = FULL
    try:
        lines.clear()
        g.run_tick(spark, state, 4)
        assert any("time to detect alerts=0 " in ln for ln in lines), lines
        assert _content(spark, "run-tick") == tick3
        try:
            g.run_tick(spark, state, 5)
            raise AssertionError("second consecutive baseline failure did not raise")
        except RuntimeError as e:
            assert "consecutive" in str(e), e
        # Also on a tick whose operations pass found nothing to monitor yet.
        real_tm = (g.TM_PARAMS, g.tm_pass_due, g.run_tm_operations, g.tm_pass_not_ready)
        g.TM_PARAMS = {**g.TM_PARAMS, "enabled": True}
        g.tm_pass_due = lambda *_a, **_k: True
        g.run_tm_operations = lambda *_a, **_k: []
        g.tm_pass_not_ready = lambda _r: True
        try:
            g.run_tick(spark, state, 5)
            raise AssertionError("a baseline failure on a not-ready tick did not raise")
        except RuntimeError as e:
            assert "consecutive" in str(e), e
        finally:
            g.TM_PARAMS, g.tm_pass_due, g.run_tm_operations, g.tm_pass_not_ready = real_tm
    finally:
        g.build_baseline_dashboards, g.MAX_CONSECUTIVE_FAILURES = real_baseline, real_max

    # A tick that fails after taking in new rows leaves their baseline days
    # pending: the next tick, with nothing new, still rewrites them.
    g.run_tick(spark, state, 6)  # clears what the failing baseline left pending
    assert state.baseline_cut is None
    tick6 = _content(spark, "run-tick")
    real_detect = g.run_detection_rules

    def detection_down(*_a, **_k):
        raise RuntimeError("detection down")

    g.run_detection_rules = detection_down
    _append(spark, 3, time.time() - 10)
    try:
        g.run_tick(spark, state, 7)
        raise AssertionError("the failing tick did not raise")
    except RuntimeError as e:
        assert "detection down" in str(e), e
    finally:
        g.run_detection_rules = real_detect
    # Tick 8 measures against tick 7's carried baseline: the alerts new since
    # tick 6, though the rows came in on tick 7.
    lines.clear()
    g.run_tick(spark, state, 8)
    new8 = set(_content(spark, "run-tick")) - set(tick6)
    ttd8 = [ln for ln in lines if "time to detect alerts=" in ln]
    assert new8 and len(ttd8) == 1 and f"alerts={len(new8)} " in ttd8[0], (ttd8, new8)

    def baseline_rows(df):
        return sorted(
            (
                r["dashboard_date"],
                r["alert_count"],
                r["entity_count"],
                r["total_alerted_amount_usd"],
            )
            for r in df.collect()
        )

    want = g.build_baseline_dashboards(spark.table("lakehouse.silver.transactions"), "x")
    got = spark.table("lakehouse.gold.daily_dashboards").where("rule_id = 'baseline'")
    assert baseline_rows(got) == baseline_rows(want), (baseline_rows(got), baseline_rows(want))
    drained = _content(spark, "run-tick")

    # Equivalence: the batch driver over the same silver writes the same
    # content, rule by rule.
    gf.run_detection_rules(
        spark,
        spark.table("lakehouse.silver.transactions"),
        "run-batch",
        rules=g.CONTINUOUS_RULES,
    )
    assert _content(spark, "run-batch") == drained


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <warehouse> <jars>), which puts src and
    # the scripts on PYTHONPATH.
    _spark = _session(sys.argv[1], sys.argv[2])
    try:
        _check(_spark)
    finally:
        _spark.stop()
    print("CHECK OK")
