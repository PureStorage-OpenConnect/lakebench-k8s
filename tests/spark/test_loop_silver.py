"""Executed against a local Iceberg catalog: the loop's silver stage
(loop_silver_financial.py) against the batch silver build.

One fresh interpreter (its own JVM) builds silver three ways over a small
hand-built bronze whose files are keyed by slice as datagen keys them:

* the loop stage once per iteration: the first iteration reads slices 0, 1 and
  2, the second slice 16, the third slice 17, while the bronze directory also
  holds files of slices 3, 18 and 59 that no iteration reads;
* the batch build's own functions over all the rows of the slices read.

Transactions, entities, accounts, statements, edges (summed per pair) and
profiles must agree. The columns a stream fills or stamps differently are left
out by name, below, each with its reason. A retried iteration leaves silver as
it was, a later iteration's files never rewrite an earlier one's, and the
contracts (a skipped iteration, a slice with no files, a file that names no
slice) fail with their reason and write nothing. A second run's first
iteration starts silver from empty.

Needs the Iceberg Spark runtime jar in LB_SPARK_TEST_JARS (see
tests/spark/conftest.py).
"""

from __future__ import annotations

import contextlib
import io
import math
import os
import shutil
import sys
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

pytestmark = pytest.mark.requires_jars("iceberg")

RUN = "run-20261101-000000-abc123"
OTHER_RUN = "run-20261102-000000-def456"
CATALOG = "lh"

# Columns left out of a comparison, and why.
#   transactions, statements:  _batch_id, _stream_id   the stream stamps (stream id, iteration);
#                                                      batch stamps (NULL or cycle, 'batch')
#   accounts:     last_entry_seq, last_book_ts         only the stream keeps the prior-state
#                                                      columns; batch writes NULL
#   profiles:     profile_updated_ts                   batch stamps the data clock, stream the
#                                                      newest event time of the batch
#   profiles:     _stream_id, _batch_id                the stream stamps its own key
#   edges:        the rows themselves                  one row per pair and iteration in the
#                                                      stream, one per pair in batch; compared
#                                                      summed per pair, with the lifetime
#                                                      first and last seen
STAMPS = ("_batch_id", "_stream_id")
ACCOUNT_STREAM_ONLY = ("last_entry_seq", "last_book_ts")
PROFILE_UNCOMPARED = ("profile_updated_ts", "_stream_id", "_batch_id")

SCHEMA = (
    "txn_id string, uetr string, "
    "dbtr struct<nm:string, ctry_of_res:string, "
    "pstl_adr:struct<twn_nm:string, strt_nm:string>, id:struct<lei:string>>, "
    "cdtr struct<nm:string, ctry_of_res:string, "
    "pstl_adr:struct<twn_nm:string, strt_nm:string>, id:struct<lei:string>>, "
    "dbtr_agt struct<bicfi:string>, cdtr_agt struct<bicfi:string>, "
    "dbtr_acct struct<iban:string, ccy:string>, cdtr_acct struct<iban:string, ccy:string>, "
    "intrmy_agt_1 struct<bicfi:string>, "
    "intrmy_agt_2 struct<bicfi:string>, "
    "intrmy_agt_3 struct<bicfi:string>, "
    "intr_bk_sttlm_amt decimal(18,2), intr_bk_sttlm_ccy string, "
    "cre_dt_tm timestamp, purp_cd string, "
    "rgltry_rptg array<string>, msg_id string"
)

# party key -> (reported name, country, town, LEI, IBAN). A2 is party A under
# another reported name (same LEI, so the same entity). C has no LEI: its
# entity id is a hash of name, country and town.
PARTIES = {
    "A": ("ACME LTD", "US", "BOSTON", "LEI-ACME", "IBAN-A"),
    "A2": ("ACME CORP", "US", "BOSTON", "LEI-ACME", "IBAN-A"),
    "B": ("BETA GMBH", "DE", "BERLIN", "LEI-BETA", "IBAN-B"),
    "C": ("CHARLIE INC", "GB", "LONDON", None, "IBAN-C"),
    "D": ("DELTA PLC", "GB", "MANCHESTER", "LEI-DELTA", "IBAN-D"),
    "E": ("ECHO SA", "FR", "PARIS", "LEI-ECHO", "IBAN-E"),
    "F": ("FOXTROT BANK", "SG", "SINGAPORE", "LEI-FOX", "IBAN-F"),
    "G": ("GOLF BV", "NL", "AMSTERDAM", "LEI-GOLF", "IBAN-G"),
    "Z": ("ZULU LLC", "CH", "ZURICH", "LEI-ZULU", "IBAN-Z"),
}

BASE = datetime(2024, 1, 1)


def _at(day, hour):
    return BASE + timedelta(days=day, hours=hour)


# Slice -> (txn id, originator party, beneficiary party, time, amount). Every
# payment has its own time, and each party's payments come in time order across
# slices, as one datagen run delivers them.
#
# * D's first activity in its slice is a receive (T10) followed by a send (T11),
#   and D is new to silver in that slice.
# * B, in slice 17, receives (T16) and then sends (T17), and B is old.
# * G only receives in slice 2 and sends in slice 17, so its account's winning
#   row moves from the creditor side to the debtor side in a later iteration.
# * A is reported as ACME CORP in slice 17, after ACME LTD.
# * E only sends and F only receives.
# * The pair A to B repeats across slices.
SLICES = {
    0: [
        ("T01", "A", "B", _at(0, 1), "100.00"),
        ("T02", "A", "C", _at(1, 2), "250.50"),
        ("T03", "B", "C", _at(2, 3), "75.25"),
        ("T04", "C", "A", _at(3, 4), "40.00"),
    ],
    1: [
        ("T05", "A", "B", _at(10, 1), "120.00"),
        ("T06", "B", "A", _at(11, 2), "60.00"),
        ("T07", "C", "B", _at(12, 3), "33.33"),
    ],
    2: [
        ("T08", "A", "C", _at(20, 1), "500.00"),
        ("T09", "B", "C", _at(21, 2), "10.00"),
        ("T09B", "A", "G", _at(22, 5), "5.00"),
    ],
    16: [
        ("T10", "A", "D", _at(30, 1), "80.00"),
        ("T11", "D", "B", _at(31, 2), "45.00"),
        ("T12", "C", "D", _at(32, 3), "22.00"),
        ("T13", "C", "A", _at(33, 4), "15.00"),
    ],
    17: [
        ("T14", "D", "A", _at(40, 1), "90.00"),
        ("T15", "E", "F", _at(41, 2), "12.00"),
        ("T16", "A2", "B", _at(42, 3), "130.00"),
        ("T17", "B", "D", _at(43, 4), "55.55"),
        ("T18", "G", "A", _at(44, 5), "7.00"),
    ],
}
# Files bronze holds that no iteration reads, from party Z.
UNREAD = {
    3: [("Z01", "Z", "A", _at(50, 1), "999.00")],
    18: [("Z02", "Z", "B", _at(60, 1), "888.00")],
    59: [("Z03", "A", "Z", _at(70, 1), "777.00")],
}
# The iterations: (iteration, slices it reads).
ITERATIONS = [(1, [0, 1, 2]), (2, [16]), (3, [17])]


def test_loop_silver_equals_the_batch_build(tmp_path, spark_subprocess, spark_jars):
    proc = spark_subprocess(__file__, tmp_path, spark_jars.classpath, timeout=1800)
    assert "CHECK OK" in proc.stdout


def _session(work, jars):
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[1]")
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


def _row(txn_id, orig, ben, ts, amount):
    def party(key):
        name, country, town, lei, _ = PARTIES[key]
        return (name, country, (town, "MAIN ST"), (lei,))

    return (
        txn_id,
        f"UETR-{txn_id}",
        party(orig),
        party(ben),
        ("MERIUS2L",),
        ("NRTHGB3X",),
        (PARTIES[orig][4], "USD"),
        (PARTIES[ben][4], "USD"),
        (None,),
        (None,),
        (None,),
        Decimal(amount),
        "USD",
        ts,
        "SALA",
        [],
        f"MSG-{txn_id}",
    )


def _rows(spec):
    return [_row(*payment) for payment in spec]


def _stage(spark, bronze, slice_no, spec):
    """Write a slice's payments as two bronze files named as datagen names them."""
    rows = _rows(spec)
    halves = [rows[: len(rows) // 2 or 1], rows[len(rows) // 2 or 1 :]]
    for file_id, part in enumerate(h for h in halves if h):
        scratch = f"{bronze}/_scratch-{slice_no}-{file_id}"
        spark.createDataFrame(part, SCHEMA).coalesce(1).write.parquet(scratch)
        [made] = [
            f for f in os.listdir(scratch) if f.startswith("part-") and f.endswith(".parquet")
        ]
        name = (
            f"part-{file_id:06d}.parquet"
            if slice_no == 0
            else f"part-c{slice_no:03d}-{file_id:06d}.parquet"
        )
        os.replace(f"{scratch}/{made}", f"{bronze}/{name}")
        shutil.rmtree(scratch)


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


def _loop_env(run, k, slices):
    return {
        "LB_LOOP_RUN_ID": run,
        "LB_LOOP_ITERATION": str(k),
        "LB_LOOP_SLICES": ",".join(str(s) for s in slices),
    }


def _table(spark, name):
    return spark.table(f"{CATALOG}.silver.{name}")


def _freeze(value):
    """A row's value as something that hashes: arrays and structs as tuples."""
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(v) for v in value)
    return value


def _same(what, loop, batch, columns):
    """The two frames hold the same rows on *columns*, each row as often in one
    as in the other (a repeated row is a difference). Compared as Python
    values, so an int column and a bigint column agree."""
    left = Counter(_freeze(tuple(r)) for r in loop.select(*columns).collect())
    right = Counter(_freeze(tuple(r)) for r in batch.select(*columns).collect())
    assert left == right, (what, list((left - right).items())[:3], list((right - left).items())[:3])
    assert sum(left.values()) > 0, what


def _close(a, b):
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-9)


def _compare(spark, payments):
    """Silver as the loop stage left it equals the batch build over *payments*."""
    import silver_build_financial as sbf
    from pyspark.sql import functions as F

    bronze = spark.createDataFrame(_rows(payments), SCHEMA)
    txns = sbf.build_transactions(bronze)
    entities = sbf.build_entities(txns, bronze, None)
    placeholder = sbf.build_accounts(bronze, None)
    statements = sbf.build_statements(bronze, placeholder)
    accounts = sbf.update_accounts_balance(placeholder, statements)
    edges = sbf.build_edges(txns)
    profiles = sbf.build_entity_profiles(txns, date(2024, 12, 31))

    def keep(frame, left_out):
        return [c for c in frame.columns if c not in left_out]

    _same("transactions", _table(spark, "transactions"), txns, keep(txns, STAMPS))
    _same("entities", _table(spark, "entities"), entities, entities.columns)
    _same(
        "accounts",
        _table(spark, "accounts"),
        accounts,
        keep(accounts, ACCOUNT_STREAM_ONLY),
    )
    _same(
        "account_statements",
        _table(spark, "account_statements"),
        statements,
        keep(statements, STAMPS),
    )

    def per_pair(frame):
        return frame.groupBy("source_entity_id", "target_entity_id").agg(
            F.sum("cumulative_amount_usd").alias("amount"),
            F.sum("txn_count").alias("txns"),
            F.min("first_seen_ts").alias("first_seen"),
            F.max("last_seen_ts").alias("last_seen"),
        )

    pairs = per_pair(edges)
    _same("edges", per_pair(_table(spark, "counterparty_edges")), pairs, pairs.columns)

    batch_rows = {r["entity_id"]: r for r in profiles.collect()}
    loop_rows = {r["entity_id"]: r for r in _table(spark, "entity_profiles").collect()}
    assert set(loop_rows) == set(batch_rows), (sorted(loop_rows), sorted(batch_rows))
    exact = (
        "txn_count_out",
        "txn_count_in",
        "txn_count_total",
        "distinct_counterparties_out",
        "distinct_counterparties_in",
        "first_seen_ts",
        "last_seen_ts",
        "active_span_days",
        "_first_out_ts",
        "_last_out_ts",
        "total_sent_usd",
        "total_received_usd",
    )
    near = ("avg_amount_usd", "stddev_amount_usd", "avg_gap_days", "passthrough_ratio", "_m2")
    assert {"entity_id", *exact, *near, *PROFILE_UNCOMPARED} == set(profiles.columns), (
        profiles.columns
    )
    for eid, b in batch_rows.items():
        s = loop_rows[eid]
        for c in exact:
            assert b[c] == s[c], (eid, c, b[c], s[c])
        for c in near:
            assert _close(b[c], s[c]), (eid, c, b[c], s[c])


def _snapshot_files(spark, name):
    return {
        r["file_path"]
        for r in spark.sql(f"SELECT file_path FROM {CATALOG}.silver.{name}.data_files").collect()
    }


def _main_snapshot(spark, name):
    rows = spark.sql(f"SELECT snapshot_id FROM {CATALOG}.silver.{name}.refs WHERE name = 'main'")
    return rows.collect()[0]["snapshot_id"]


def _fails(module, loop_common, env, text):
    try:
        _run(module, env)
    except loop_common.LoopContractError as e:
        assert text in str(e), (text, str(e))
    else:
        raise AssertionError(f"the stage ran; expected: {text}")


def _check(spark, work):
    from pyspark.sql import functions as F

    bronze = f"{work}/bronze/pacs"
    os.makedirs(bronze)
    for slice_no, spec in {**SLICES, **UNREAD}.items():
        _stage(spark, bronze, slice_no, spec)
    os.environ.update(
        {
            "LB_BRONZE_URI": f"file://{work}/bronze/",
            "LB_FINANCIAL_BRONZE_PREFIX": "pacs008/",
            "LB_FINANCIAL_PACS_PATH": "pacs/",
        }
    )

    import loop_common
    import loop_silver_financial as loop_silver
    import silver_stream_financial as ss

    # No KYC masters in a hand-built corpus.
    ss._kyc = lambda _spark: None
    calls = []
    real_merge = ss._merge_batch

    def watched(frame, batch_id):
        context = spark.sparkContext
        files = sorted(frame.inputFiles())
        calls.append(
            {
                "batch_id": batch_id,
                "stream": context.getLocalProperty("sql.streaming.queryId"),
                "batch_property": context.getLocalProperty("streaming.sql.batchId"),
                "slices": sorted({loop_silver.slice_of(f.rsplit("/", 1)[-1]) for f in files}),
            }
        )
        return real_merge(frame, batch_id)

    ss._merge_batch = watched
    stream = f"loop-{RUN}"

    # -- three iterations equal one batch build over the same bronze ----------
    held = []
    files_after = []
    for k, slices in ITERATIONS:
        held.extend(p for s in slices for p in SLICES[s])
        out = _run(loop_silver, _loop_env(RUN, k, slices))
        assert "=== JOB METRICS: silver-build ===" in out, out
        assert f"silver_transactions_rows: {len(held)}" in out, out
        files_after.append(
            {
                t: _snapshot_files(spark, t)
                for t in ("transactions", "counterparty_edges", "account_statements")
            }
        )
        # The stream's handler ran once, on this iteration's slices and no
        # others, as batch k of the run's stream, and left no property behind.
        assert calls[-1] == {
            "batch_id": k,
            "stream": stream,
            "batch_property": str(k),
            "slices": slices,
        }, calls[-1]
        assert spark.sparkContext.getLocalProperty("sql.streaming.queryId") is None
        assert spark.sparkContext.getLocalProperty("streaming.sql.batchId") is None
        _compare(spark, list(held))

    # Rows carry the run's stream id and the iteration; each iteration is sealed.
    stamps = {
        (r["_stream_id"], r["_batch_id"]): r["n"]
        for r in _table(spark, "transactions")
        .groupBy("_stream_id", "_batch_id")
        .agg(F.count("*").alias("n"))
        .collect()
    }
    assert stamps == {
        (stream, 1): sum(len(SLICES[s]) for s in (0, 1, 2)),
        (stream, 2): len(SLICES[16]),
        (stream, 3): len(SLICES[17]),
    }, stamps
    sealed = sorted(
        (r["stream_id"], r["batch_id"]) for r in _table(spark, "silver_batch_versions").collect()
    )
    assert sealed == [(stream, 1), (stream, 2), (stream, 3)], sealed
    # Nothing of the slices no iteration read, whole slices or party Z's name.
    unread_ids = {p[0] for spec in UNREAD.values() for p in spec}
    assert not {r["txn_id"] for r in _table(spark, "transactions").collect()} & unread_ids
    assert not [r for r in _table(spark, "entities").collect() if r["name"] == PARTIES["Z"][0]]

    # An iteration appends: the files an earlier iteration's tables held are
    # all still there, and each iteration added files.
    for table in ("transactions", "counterparty_edges", "account_statements"):
        for earlier, later in zip(files_after, files_after[1:], strict=False):
            assert earlier[table] < later[table], (table, len(earlier[table]), len(later[table]))
    snapshots = spark.sql(
        f"SELECT operation FROM {CATALOG}.silver.transactions.snapshots"
    ).collect()
    assert {r["operation"] for r in snapshots} <= {"append", "delete"}, snapshots

    # D's first activity in its slice is a receive, then a send; its first
    # seen time is the receive's.
    receive = _table(spark, "transactions").where("txn_id = 'T10'").collect()[0]
    sent = _table(spark, "transactions").where("txn_id = 'T11'").collect()[0]
    assert sent["originator_id"] == receive["beneficiary_id"]
    assert receive["txn_timestamp"] < sent["txn_timestamp"]
    profile = (
        _table(spark, "entity_profiles").where(f"entity_id = {sent['originator_id']}").collect()[0]
    )
    assert profile["first_seen_ts"] == receive["txn_timestamp"], profile
    assert profile["active_span_days"] == 13.0, profile
    # ACME CORP sorts before ACME LTD: the later report wins on the dimension.
    names = {r["name"] for r in _table(spark, "entities").where("country = 'US'").collect()}
    assert names == {"ACME CORP"}, names

    # -- a retried iteration leaves silver as it was ---------------------------
    snapshot_before = _main_snapshot(spark, "counterparty_edges")
    held_rows = {
        t: _table(spark, t).count()
        for t in (
            "transactions",
            "counterparty_edges",
            "account_statements",
            "counterparty_pairs",
            "silver_batch_versions",
        )
    }
    _run(loop_silver, _loop_env(RUN, 3, [17]))
    # The replay path deleted this iteration's edges before writing them again.
    assert _main_snapshot(spark, "counterparty_edges") != snapshot_before
    for table, n in held_rows.items():
        assert _table(spark, table).count() == n, (table, n)
    _compare(spark, list(held))

    # -- the contracts write nothing ---------------------------------------
    snapshots_before = {t: _main_snapshot(spark, t) for t in ("transactions", "counterparty_edges")}
    # A skipped iteration: iteration 4 is not sealed.
    _fails(loop_silver, loop_common, _loop_env(RUN, 5, [17]), "iteration 4 is not sealed")
    # Another run's iteration 2 has no history under its stream id.
    _fails(loop_silver, loop_common, _loop_env(OTHER_RUN, 2, [16]), "iteration 1 is not sealed")
    # A slice with no files.
    _fails(loop_silver, loop_common, _loop_env(RUN, 4, [5]), "slice 5 has no bronze files")
    # A file that names no slice.
    shutil.copy(f"{bronze}/part-c017-000000.parquet", f"{bronze}/stray.parquet")
    _fails(
        loop_silver,
        loop_common,
        _loop_env(RUN, 4, [17]),
        "stray.parquet is not a bronze slice file",
    )
    os.remove(f"{bronze}/stray.parquet")
    # The slice list itself.
    _fails(
        loop_silver,
        loop_common,
        _loop_env(RUN, 4, [17]) | {"LB_LOOP_SLICES": "17,17"},
        "LB_LOOP_SLICES",
    )
    assert {t: _main_snapshot(spark, t) for t in snapshots_before} == snapshots_before

    # -- the first iteration of another run starts silver from empty -------------
    first = [p for s in (0, 1, 2) for p in SLICES[s]]
    _run(loop_silver, _loop_env(OTHER_RUN, 1, [0, 1, 2]))
    other = f"loop-{OTHER_RUN}"
    assert {r["_stream_id"] for r in _table(spark, "transactions").collect()} == {other}
    assert {r["_stream_id"] for r in _table(spark, "counterparty_pairs").collect()} == {other}
    assert [
        (r["stream_id"], r["batch_id"]) for r in _table(spark, "silver_batch_versions").collect()
    ] == [(other, 1)]
    _compare(spark, first)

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
