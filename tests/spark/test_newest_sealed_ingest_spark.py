"""``gold_refresh_financial`` reports the newest ingest_ts over the SEALED
rows detection saw, not over the whole pinned snapshot, and finds it from
the rows each tick reads anyway instead of scanning silver.

ingest_ts is the bronze file-landing time carried into silver; a later
micro-batch can carry an older ingest_ts than an earlier one, and the
in-flight unsealed batch can carry a NEWER ingest_ts than every sealed row.
The freshness metric must name a row detection processed, so it is the true
max over the sealed set, whatever the unsealed tail carries. Each tick's
``tick_position`` read returns the max over the batches new to that tick,
and ``TickState.saw_ingest`` carries the max across ticks; this test pins
that the carried value equals a direct max over the sealed frame at every
tick, and that a later tick's own value covers only its new batches.

The same child checks the sealed-batch semi-join itself: ``_pin_silver``
hides the unsealed batch's ghost rows on the pinned-snapshot path and on the
fallback path taken when the snapshot lookup returns None.

Runs in a Spark child (``spark_subprocess``) with the Iceberg jar on the
driver classpath at JVM launch.
"""

from __future__ import annotations

import json
import sys
import tempfile

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")


@pytest.fixture(scope="module")
def out(spark_subprocess, spark_jars):
    res = spark_subprocess(__file__, spark_jars.classpath, timeout=600)
    return json.loads(res.stdout.strip().splitlines()[-1])


def test_newest_sealed_ingest_is_carried_across_ticks(out):
    # Tick 1 reads every sealed row: the newest is batch 1's.
    assert out["t1_carried"] == out["t1_sealed_direct"] == out["b1"], out
    # Tick 2: the unsealed batch 2 is newer than any sealed row and is not
    # read, so nothing is new and the sealed max is kept.
    assert out["t2_new"] is None, out
    assert out["t2_carried"] == out["t2_sealed_direct"] == out["b1"], out
    assert out["t2_carried"] < out["t2_snapshot_max"], out
    # Tick 3: batch 2 is sealed now, with batch 3 landing older than it.
    assert out["t3_new"] == out["b2"], out
    assert out["t3_carried"] == out["t3_sealed_direct"] == out["b2"], out
    # Tick 4 reads only batch 4, which landed before every other batch; the
    # carried max does not move back.
    assert out["t4_new"] == out["b4"], out
    assert out["t4_carried"] == out["t4_sealed_direct"] == out["b2"], out


def test_pin_silver_and_fallback_hide_ghost_rows(out):
    # 2 sealed batches (6 rows) + 1 unsealed batch (3 rows).
    assert out["raw_row_count"] == 9, out
    # Pinned snapshot path (has a current snapshot) semi-joins.
    assert out["pinned_row_count"] == 6, out
    # Fallback path (snapshot lookup returns None) also semi-joins.
    assert out["fallback_row_count"] == 6, out
    assert out["fallback_sid"] is None and out["fallback_versions"] == "none", out
    # The pinned path names the versions snapshot it read.
    assert out["versions_used_is_vsid"], out


_TXNS_DDL = """
CREATE TABLE lh.silver.transactions (
    txn_id           STRING NOT NULL,
    _stream_id       STRING,
    _batch_id        BIGINT,
    ingest_ts        TIMESTAMP,
    txn_timestamp    TIMESTAMP
) USING iceberg
"""

_VERSIONS_DDL = """
CREATE TABLE lh.silver.silver_batch_versions (
    stream_id      STRING NOT NULL,
    batch_id       BIGINT NOT NULL,
    committed_at   TIMESTAMP NOT NULL
) USING iceberg
"""


def _run(jars):
    from datetime import datetime

    from pyspark.sql import SparkSession

    with tempfile.TemporaryDirectory() as work:
        spark = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.jars", jars)
            .config("spark.sql.shuffle.partitions", "2")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.lh", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.lh.type", "hadoop")
            .config("spark.sql.catalog.lh.cache-enabled", "false")
            .config("spark.sql.catalog.lh.warehouse", f"file://{work}/wh")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        import gold_refresh_financial as gr

        gr.CATALOG = "lh"
        gr.SILVER_TXNS = "silver.transactions"
        gr.SILVER_BATCH_VERSIONS = "silver.silver_batch_versions"

        spark.sql("CREATE NAMESPACE IF NOT EXISTS lh.silver")
        spark.sql(_TXNS_DDL)
        spark.sql(_VERSIONS_DDL)

        schema = (
            "txn_id STRING, _stream_id STRING, _batch_id BIGINT, ingest_ts TIMESTAMP,"
            " txn_timestamp TIMESTAMP"
        )

        def _write(stream_id, batch_id, ingest):
            rows = [
                (f"T{stream_id}-{batch_id}-{i}", stream_id, batch_id, ingest, ingest)
                for i in range(3)
            ]
            spark.createDataFrame(rows, schema).writeTo("lh.silver.transactions").append()

        def _seal(stream_id, batch_id):
            spark.sql(
                "INSERT INTO lh.silver.silver_batch_versions "
                f"VALUES ('{stream_id}', {batch_id}, current_timestamp())"
            )

        from pyspark.sql.functions import max as _max
        from pyspark.sql.functions import unix_micros as _um

        def _direct(df):
            return df.agg(_um(_max("ingest_ts")).alias("t")).collect()[0]["t"] / 1e6

        def _s(ts):
            return (ts - datetime(1970, 1, 1)).total_seconds()

        state = gr.TickState(0.0)
        seen = None

        def _tick():
            nonlocal seen
            txns, *_ = gr._pin_silver(spark)
            _cut, seen, new_us = gr.tick_position(txns, seen)
            return txns, new_us, state.saw_ingest(new_us)

        b0 = datetime(2024, 6, 1, 0, 0, 0)
        b1 = datetime(2024, 6, 1, 9, 0, 0)
        b2 = datetime(2024, 6, 1, 12, 0, 0)
        b3 = datetime(2024, 6, 1, 3, 0, 0)
        b4 = datetime(2024, 5, 31, 0, 0, 0)

        # Tick 1: batches 0 and 1 sealed; batch 1 landed later.
        _write("S1", 0, b0)
        _seal("S1", 0)
        _write("S1", 1, b1)
        _seal("S1", 1)
        txns, _new, t1_carried = _tick()
        t1_sealed_direct = _direct(txns)

        # Tick 2: batch 2 is in flight (written, not sealed) and newer than
        # every sealed row.
        _write("S1", 2, b2)
        txns, t2_new, t2_carried = _tick()
        t2_sealed_direct = _direct(txns)
        sid = gr._current_snapshot(spark, "lh.silver.transactions")
        t2_snapshot_max = _direct(gr.read_at_snapshot(spark, "lh.silver.transactions", sid))
        raw_row_count = spark.table("lh.silver.transactions").count()
        pinned_row_count = txns.count()
        _txns, _sid, versions_used, *_ = gr._pin_silver(spark)
        vsid = gr._current_snapshot(spark, "lh.silver.silver_batch_versions")

        # Force the fallback path: _current_snapshot returns None.
        real_current_snapshot = gr._current_snapshot
        gr._current_snapshot = lambda _s, _fq: None
        try:
            txns_fb, sid_fb, versions_fb, *_ = gr._pin_silver(spark)
            fallback_row_count = txns_fb.count()
        finally:
            gr._current_snapshot = real_current_snapshot

        # Tick 3: batch 2 sealed, batch 3 sealed with an older landing.
        _seal("S1", 2)
        _write("S1", 3, b3)
        _seal("S1", 3)
        txns, t3_new, t3_carried = _tick()
        t3_sealed_direct = _direct(txns)

        # Tick 4: batch 4 landed before every other batch.
        _write("S1", 4, b4)
        _seal("S1", 4)
        txns, t4_new, t4_carried = _tick()
        t4_sealed_direct = _direct(txns)

        out = {
            "b1": _s(b1),
            "b2": _s(b2),
            "b4": _s(b4),
            "t1_carried": t1_carried,
            "t1_sealed_direct": t1_sealed_direct,
            "t2_new": t2_new,
            "t2_carried": t2_carried,
            "t2_sealed_direct": t2_sealed_direct,
            "t2_snapshot_max": t2_snapshot_max,
            "t3_new": t3_new / 1e6,
            "t3_carried": t3_carried,
            "t3_sealed_direct": t3_sealed_direct,
            "t4_new": t4_new / 1e6,
            "t4_carried": t4_carried,
            "t4_sealed_direct": t4_sealed_direct,
            "raw_row_count": int(raw_row_count),
            "pinned_row_count": int(pinned_row_count),
            "fallback_row_count": int(fallback_row_count),
            "fallback_sid": sid_fb,
            "fallback_versions": versions_fb,
            "versions_used_is_vsid": versions_used == str(vsid),
        }
        print(json.dumps(out))
        spark.stop()


if __name__ == "__main__":
    _run(sys.argv[1])
