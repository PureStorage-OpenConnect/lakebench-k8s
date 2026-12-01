"""Executed against a local Iceberg catalog: the loop's gold stage
(loop_gold_financial.py) against full passes over the same silver.

One fresh interpreter (its own JVM) runs the stage once per iteration over one
synthetic corpus delivered in four event-time slices (the first holds most of
the history, as a loop's starting history does), each sealed in
silver_batch_versions as the loop's silver stage seals its own. The corpus has
every rule's pattern, and a sanctions list version published inside the second
slice. Each run is a new driver: all it knows of the earlier ones is the
manifest on disk.

After the last iteration:

* W2, W3, W17, W1, W4, W7 and W8 alerts equal a full pass over the final
  silver;
* the W5 transaction screen and W6 equal a full pass with the continuous
  parameters (30-day case windows), and the W5 rescreen alerts equal the
  rescreen of a full pass.

Along the way: the first iteration is a full pass for every incremental rule,
a later one reads less than the whole history (the bounds the engine reports),
the alerts an earlier iteration left outside the spans a pass rewrites are the
same rows afterwards (same alert id) with the current run id, the rescreen
alerts of the publication's iteration survive the iterations after it, a
retried iteration leaves the same alerts, and an iteration whose predecessor
left no manifest is refused before any gold table is written.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import contextlib
import io
import os
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")

RUN = "run-20261201-000000-abc123"
CATALOG = "lh"
STREAM = f"loop-{RUN}"
T0 = datetime(2024, 1, 1, tzinfo=timezone.utc)
# Hours after T0 at which slices 1, 2 and 3 end; the rest is slice 4.
SLICE_ENDS = (2400, 3000, 3400)
# A customer that is dormant for 129 days, then pays 6,000; a payee in a
# synthetic high-risk corridor country.
DORMANT = 49
CORRIDOR = 48
PUBLISHED_DAY = 110
INCREMENTAL = (
    "W2_structuring",
    "W3_round_tripping",
    "W17_layering_chain",
    "W5_sanctions_match",
    "W6_pep_counterparty",
)
WHOLE_RULES = (
    "W1_connected_components",
    "W4_risk_propagation",
    "W7_cross_border_high_risk",
    "W8_dormant_reactivation",
)

COLUMNS = (
    "uetr string, originator_id bigint, beneficiary_id bigint, txn_timestamp timestamp, "
    "txn_amount decimal(18,2), txn_currency string, txn_amount_usd decimal(18,2), "
    "cross_border boolean, rptd_beneficiary_name string, _stream_id string, _batch_id bigint"
)


def test_loop_gold_equals_full_passes_over_the_same_silver(tmp_path, spark_subprocess, spark_jars):
    proc = spark_subprocess(__file__, tmp_path, spark_jars.classpath, timeout=3600)
    assert "CHECK OK" in proc.stdout


def _session(work, jars):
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
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", f"file://{work}/wh")
        .getOrCreate()
    )


def _watchlist(spark, path):
    """The corpus watchlist of the incremental-detection test, with the version 2
    publication moved into the second slice."""
    d = datetime(2023, 12, 1).date()
    late = (T0 + timedelta(days=PUBLISHED_DAY)).date()
    rows = [
        ("sanctions", "S-1", 1, d, d, None, "IVAN PETROV SMIRNOV", []),
        ("pep", "P-1", 1, d, d, None, "MARIA LOPEZ GARCIA", ["MARIA L GARCIA"]),
        ("sanctions", "S-2", 2, late, late, None, "OLEG IVANOV KUZNETSOV", []),
        ("sanctions", "S-3", 1, d, d, "CN", "CHEN WEI ZHANG", []),
    ]
    spark.createDataFrame(
        rows,
        "list_type string, list_id string, list_version int, version_published_date date, "
        "listed_date date, country string, name string, aliases array<string>",
    ).write.mode("overwrite").parquet(path)


def _slice_of(hours):
    for number, end in enumerate(SLICE_ENDS, start=1):
        if hours < end:
            return number
    return len(SLICE_ENDS) + 1


def _slices():
    """{slice: [(uetr, originator, beneficiary, hours, usd)]}: the corpus of the
    incremental-detection test plus a payer into the corridor country and a
    dormant customer."""
    import test_incremental_detection_spark as base

    rows = list(base._corpus())
    n = len(rows)
    for i in range(6):
        rows.append((f"c{n + i:05d}", 5, CORRIDOR, 100.0 + 400 * i, 800.0))
    rows.append((f"d{n:05d}", DORMANT, 1, 24.0, 100.0))
    rows.append((f"d{n + 1:05d}", DORMANT, 1, 3100.0, 6000.0))
    out: dict[int, list] = {}
    for row in rows:
        out.setdefault(_slice_of(row[3]), []).append(row)
    assert sorted(out) == [1, 2, 3, 4], sorted(out)
    return out


def _entities(spark):
    import test_incremental_detection_spark as base

    ids = [(e, True, "US") for e in [*range(1, 42), DORMANT]]
    ids += [(e, False, "US") for e in base.NAMES]
    ids += [(CORRIDOR, False, "AE")]
    spark.createDataFrame(
        [(e, c, ctry, "low") for e, c, ctry in ids],
        "entity_id bigint, is_customer boolean, country string, crr_tier string",
    ).writeTo(f"{CATALOG}.silver.entities").using("iceberg").create()


def _silver_slice(spark, k, rows):
    """Append slice *k* to silver.transactions as iteration *k* of the run's stream,
    then seal it."""
    import test_incremental_detection_spark as base

    frame = spark.createDataFrame(
        [
            (
                u,
                a,
                b,
                T0 + timedelta(hours=h),
                Decimal(f"{usd:.2f}"),
                "USD",
                Decimal(f"{usd:.2f}"),
                b == CORRIDOR,
                base._name(b),
                STREAM,
                k,
            )
            for u, a, b, h, usd in rows
        ],
        COLUMNS,
    )
    table = f"{CATALOG}.silver.transactions"
    if k == 1:
        frame.writeTo(table).using("iceberg").tableProperty("format-version", "2").create()
    else:
        frame.writeTo(table).append()
    versions = spark.createDataFrame([(STREAM, k)], "stream_id string, batch_id bigint")
    if k == 1:
        versions.writeTo(f"{CATALOG}.silver.silver_batch_versions").using("iceberg").create()
    else:
        versions.writeTo(f"{CATALOG}.silver.silver_batch_versions").append()


def _run(module, k):
    """Run the stage as iteration *k*: a new driver reading only the environment."""
    os.environ["LB_RUN_ID"] = f"{RUN}-c{k}"
    # The batch stage module reads its run id when it is imported.
    sys.modules.pop("gold_finalize_financial", None)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        module.main()
    return out.getvalue()


def _alerts(spark, run_id, rule=None):
    frame = spark.table(f"{CATALOG}.gold.alerts").where(f"run_id = '{run_id}'")
    if rule is not None:
        frame = frame.where(f"rule_id = '{rule}'")
    return frame.collect()


def _content(rows, alert_type=None, other=False):
    import test_incremental_detection_spark as base

    if alert_type is not None:
        rows = [r for r in rows if (r["alert_type"] == alert_type) != other]
    return base._content_rows(rows)


def _ids(rows):
    return {r["alert_id"]: r["alert_ts"] for r in rows}


def _history_days(spark):
    from pyspark.sql import functions as F

    row = spark.table(f"{CATALOG}.silver.transactions").agg(
        F.min("txn_timestamp").alias("lo"), F.max("txn_timestamp").alias("hi")
    )
    lo, hi = row.collect()[0]["lo"], row.collect()[0]["hi"]
    return (hi - lo).total_seconds() / 86_400


def _snapshot(spark, name):
    rows = spark.sql(f"SELECT snapshot_id FROM {CATALOG}.gold.{name}.refs WHERE name = 'main'")
    return rows.collect()[0]["snapshot_id"]


def _check(spark, work):
    import detection_rules as rules
    import loop_common
    import loop_gold_financial as lg
    import test_incremental_detection_spark as base
    import tm_operations

    here = Path(__file__).resolve()
    watchlist = f"file://{work}/watchlist.parquet"
    os.environ.update(
        {
            "LB_ICEBERG_CATALOG": CATALOG,
            "LB_GOLD_URI": f"file://{work}/gold/",
            "LB_FINANCIAL_WATCHLIST_PATH": watchlist,
            "LB_AML_DATA_DIR": str(
                here.parents[2] / "src" / "lakebench" / "spark" / "data" / "aml"
            ),
        }
    )
    _watchlist(spark, watchlist)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver")
    _entities(spark)
    # The operations layer reads tables a hand-built silver does not have.
    tm_operations.run_tm_operations = lambda *args, **kwargs: []

    engines: dict = {}
    real = lg.new_engine

    def watched(spark_, root, run_id, txns):
        engine = real(spark_, root, run_id, txns)
        engines[run_id] = engine
        return engine

    lg.new_engine = watched
    slices = _slices()
    manifest = f"{work}/gold/_ml_loop/scratch/{RUN}/gold/c3/manifest.json"

    seen: dict[int, dict] = {}
    for k in (1, 2, 3):
        _silver_slice(spark, k, slices[k])
        out = _run(lg, k)
        run_id = f"{RUN}-c{k}"
        inc = engines[run_id]
        # The per-rule counts and the metrics block the metrics parser reads.
        for rule in (*INCREMENTAL, *WHOLE_RULES):
            assert f"[detection] {rule}: alerts=" in out, (k, rule)
        assert "=== JOB METRICS: gold-finalize ===" in out, out
        assert "LB_ALERT_SET" in out
        # Every alert of the stage carries its run id, and only this run id.
        assert {r["run_id"] for r in _alerts(spark, run_id)} == {run_id}
        assert not [
            r for r in spark.table(f"{CATALOG}.gold.alerts").collect() if r["run_id"] != run_id
        ]
        for rule in INCREMENTAL:
            mode = inc.last[rule]["mode"]
            if k == 1:
                assert mode == "full", (rule, mode)
                assert f"[loop-gold] {rule}: mode=full read=all" in out, out
            else:
                assert mode == "region", (rule, k, mode)
                assert f"[loop-gold] {rule}: mode=incremental" in out, out
                assert inc.last[rule]["read_days"] < _history_days(spark), (
                    rule,
                    k,
                    inc.last[rule]["read_days"],
                )
        assert inc.last["W4_risk_propagation"]["mode"] == "full"
        if k == 1:
            assert inc.rescreen_full and inc.due == (), inc.due
        if k == 2:
            assert not inc.rescreen_full and inc.due == (
                (T0 - datetime(1970, 1, 1, tzinfo=timezone.utc)).days + PUBLISHED_DAY,
            )
            assert "rescreen: mode=incremental" in out, out
            # Alerts the first iteration left outside the spans this pass
            # rewrote are the same rows, now under this run id.
            carried = 0
            for rule in lg.CARRIED_RULES:
                spans = inc.write_spans(rule)
                assert spans is not None, rule
                before = seen[1][rule]
                standing = {
                    i: ts
                    for i, ts in before.items()
                    if not any(lo <= base._ts_us(ts) < hi for lo, hi in spans)
                }
                now = _ids(_alerts(spark, run_id, rule))
                assert set(standing) <= set(now), (rule, len(standing), len(now))
                carried += len(standing)
            assert carried > 0
            seen["rescreen"] = _ids(
                [
                    r
                    for r in _alerts(spark, run_id, "W5_sanctions_match")
                    if r["alert_type"] == "sanctions_rescreen"
                ]
            )
            assert seen["rescreen"], "the publication's iteration raised no rescreen alert"
        if k == 3:
            assert inc.due == ()
            assert "rescreen: mode=carried" in out, out
            now = _ids(_alerts(spark, run_id, "W5_sanctions_match"))
            assert set(seen["rescreen"]) <= set(now)
        seen[k] = {rule: _ids(_alerts(spark, run_id, rule)) for rule in lg.CARRIED_RULES}

    # -- a retried iteration leaves the same alerts --------------------------------
    before = {r: _content(_alerts(spark, f"{RUN}-c3", r)) for r in (*INCREMENTAL, *WHOLE_RULES)}
    _run(lg, 3)
    after = {r: _content(_alerts(spark, f"{RUN}-c3", r)) for r in before}
    assert before == after

    # -- an iteration whose predecessor left no manifest is refused ---------------------
    _silver_slice(spark, 4, slices[4])
    saved = Path(manifest).read_text()
    os.remove(manifest)
    snapshots = {t: _snapshot(spark, t) for t in ("alerts", "detection_status", "daily_dashboards")}
    try:
        _run(lg, 4)
    except loop_common.LoopContractError as e:
        assert "is missing" in str(e), str(e)
    else:
        raise AssertionError("iteration 4 ran without iteration 3's manifest")
    assert {t: _snapshot(spark, t) for t in snapshots} == snapshots
    Path(manifest).write_text(saved)
    out = _run(lg, 4)
    assert "[loop-gold] W17_layering_chain: mode=incremental" in out

    # -- the last iteration equals full passes over the final silver -----------------
    run_id = f"{RUN}-c4"
    txns = spark.table(f"{CATALOG}.silver.transactions")
    entities = spark.table(f"{CATALOG}.silver.entities")
    overrides = lg.rule_overrides()
    for rule in (*INCREMENTAL, *WHOLE_RULES):
        fn = rules.get_rule(rule)
        params = rules.rule_params(fn, "ref", entities)
        params.update(overrides.get(rule, {}))
        got = _alerts(spark, run_id, rule)
        if rule == "W5_sanctions_match":
            screen = _content(fn(txns, **params).collect())
            assert _content(got, "sanctions_rescreen", other=True) == screen, rule
            assert screen, "no W5 transaction screen alert"
            full = rules.get_rule(rule)(txns, silver_entities=entities, run_id="ref")
            rescreen = _content(full.collect(), "sanctions_rescreen")
            assert _content(got, "sanctions_rescreen") == rescreen, "W5 rescreen"
            assert rescreen, "no W5 rescreen alert"
        else:
            want = _content(fn(txns, **params).collect())
            assert _content(got) == want, rule
            assert want, f"no {rule} alert to compare"

    print("CHECK OK")


if __name__ == "__main__":
    # Run by spark_subprocess (argv: <work dir> <jars>), which puts the scripts
    # and tests/spark on PYTHONPATH.
    _work = sys.argv[1]
    os.environ["LB_ICEBERG_CATALOG"] = CATALOG
    _spark = _session(_work, sys.argv[2])
    try:
        _check(_spark, _work)
    finally:
        _spark.stop()
