"""Loop silver (financial): one iteration's new bronze slices appended to silver.

A loop run repeats the AML pipeline over a corpus that grows by one slice a
month. The batch silver build reads all of bronze and overwrites every silver
table, so each iteration's tag would pin a whole copy of silver. This stage
reads only the slices its iteration loaded and writes them the way the
continuous silver stream writes one micro-batch: it calls the stream's
per-batch handler once. Transactions, edges, statements and counterparty pairs
are appended, entities, accounts and entity profiles are merged, and the
batch is sealed in silver_batch_versions as the last write, so every gold
reader that filters on the sealed marker sees the iteration whole or not at
all. Silver is not rewritten: an iteration adds about a month of rows, and the
dimensions (a tenth of a percent of the rows) are the only tables it rewrites.

Environment, set for the stage by the pipeline:

  LB_LOOP_RUN_ID      the run id, without the iteration suffix
  LB_LOOP_ITERATION   the iteration, 1-based
  LB_LOOP_SLICES      the slices the iteration reads, comma separated

The cut. Datagen names a bronze file ``part-<file>.parquet`` for slice 0 and
``part-c<slice:03>-<file>.parquet`` for every later slice, so a file belongs
to exactly one slice and its name says which. The stage lists the bronze
directory and reads the files of its slices directly, so it opens nothing of
an earlier or later slice. A file of the directory it cannot place, or a slice
with no file, fails the stage.

The stream id. Every row an iteration writes carries ``(_stream_id,
_batch_id)``. The stream id is fixed for the run, taken from the run id, and
the batch id is the iteration. A retried iteration (the driver is rerun on
failure) takes the stream's replay path, which deletes what the failed attempt
wrote under its own key before writing again.

The first iteration starts silver from empty: it clears every table this stage
writes, as the batch build's overwrite does. A later iteration refuses to run
unless the previous iteration is sealed under the same stream id, so it can
never append to a history it did not build.

The stage prints the ``silver-build`` metrics block the batch build prints,
with this iteration's rows read and the table totals.
"""

from __future__ import annotations

import re
import time

from common import assert_progress, env, iceberg_table_stats, log, log_job_metrics
from loop_common import check, iteration, run_id
from loop_common import env as required_env

# The local properties Spark sets on the thread of a streaming micro-batch.
# The stream's handler reads the first; the second is the batch id.
QUERY_ID = "sql.streaming.queryId"
BATCH_ID = "streaming.sql.batchId"

# The silver tables this stage writes, by the name the stream module holds.
SILVER_TABLES = (
    "SILVER_TXNS",
    "SILVER_EDGES",
    "SILVER_ENTITIES",
    "SILVER_ACCOUNTS",
    "SILVER_STATEMENTS",
    "SILVER_PROFILES",
    "SILVER_BATCH_VERSIONS",
    "SILVER_PAIRS",
)

_SLICE_FILE = re.compile(r"^part-(?:c(\d{3})-)?\d{6,}\.parquet$")
_SLICE_LIST = re.compile(r"\d+")
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]")


def slice_of(name):
    """The slice a bronze file belongs to, or None when *name* is not a slice
    file. Slice 0 has no ``c`` part."""
    m = _SLICE_FILE.match(name)
    if m is None:
        return None
    return int(m.group(1)) if m.group(1) else 0


def cut(paths, wanted):
    """The paths of *paths* that belong to the slices in *wanted*, in their
    order. Hidden files and files that are not parquet are skipped, as Spark
    skips them; any other file must name a slice."""
    wanted_set = set(wanted)
    keep = []
    found = set()
    for path in paths:
        name = path.rsplit("/", 1)[-1]
        if name.startswith(("_", ".")) or not name.endswith(".parquet"):
            continue
        which = slice_of(name)
        check(which is not None, f"{name} is not a bronze slice file")
        if which in wanted_set:
            keep.append(path)
            found.add(which)
    for which in wanted:
        check(which in found, f"slice {which} has no bronze files")
    return keep


def slices():
    """The slices of LB_LOOP_SLICES, in the order given."""
    raw = required_env("LB_LOOP_SLICES")
    parts = raw.split(",")
    ok = all(_SLICE_LIST.fullmatch(p) for p in parts)
    found = [int(p) for p in parts] if ok else []
    check(
        ok and len(set(found)) == len(found),
        f"LB_LOOP_SLICES is not a list of distinct slice numbers: {raw!r}",
    )
    return found


def stream_id(run):
    """The stream id of the run's rows: one for every iteration, safe inside a
    SQL string literal."""
    return "loop-" + _UNSAFE.sub("_", run)


def pacs_uri():
    """The bronze pacs.008 directory, as the bronze stage names it."""
    prefix = env("LB_FINANCIAL_BRONZE_PREFIX", "pacs008/")
    return env("LB_BRONZE_URI", "s3a://lb-bronze/") + env(
        "LB_FINANCIAL_PACS_PATH", prefix.rstrip("/") + "/bronze/pacs008/"
    )


def list_bronze(spark, uri):
    """``(path, bytes)`` of every file under *uri*."""
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(uri), hconf)
    files = []
    it = fs.listFiles(path, True)
    while it.hasNext():
        status = it.next()
        if status.isFile():
            files.append((status.getPath().toString(), int(status.getLen())))
    return files


def read_slices(spark, wanted):
    """``(frame, bytes)``: the bronze rows of the slices in *wanted* and the
    size of the files they come from."""
    uri = pacs_uri()
    sizes = dict(list_bronze(spark, uri))
    check(sizes, f"no bronze files under {uri}")
    paths = cut(list(sizes), wanted)
    log(f"Bronze: {len(paths)} files of slices {wanted} under {uri}")
    return spark.read.parquet(*paths), sum(sizes[p] for p in paths)


def bootstrap(spark, ss):
    """Create the silver tables if absent, with the continuous stream's DDL and
    its column and layout upgrades, and set the write mode of the tables the
    stage merges into. All of it is idempotent."""
    from common import (
        apply_silver_write_mode,
        ensure_column,
        ensure_namespaces_for_ddl,
        ensure_partition_transform,
    )

    catalog = ss.CATALOG
    ensure_namespaces_for_ddl(
        spark,
        catalog,
        (
            ss.DDL_TXNS,
            ss.DDL_ENTITIES,
            ss.DDL_ACCOUNTS,
            ss.DDL_STATEMENTS,
            ss.DDL_EDGES,
            ss.DDL_PROFILES,
            ss.DDL_BATCH_VERSIONS,
            ss.DDL_PAIRS,
        ),
    )
    for name, ddl in (
        ("transactions", ss.DDL_TXNS),
        ("entities", ss.DDL_ENTITIES),
        ("accounts", ss.DDL_ACCOUNTS),
        ("account_statements", ss.DDL_STATEMENTS),
        ("edges", ss.DDL_EDGES),
        ("entity_profiles", ss.DDL_PROFILES),
        ("silver_batch_versions", ss.DDL_BATCH_VERSIONS),
        ("counterparty_pairs", ss.DDL_PAIRS),
    ):
        spark.sql(ddl)
        log(f"[startup] bootstrapped silver.{name}")

    for table, column, sql_type in (
        (ss.SILVER_TXNS, "_batch_id", "BIGINT"),
        (ss.SILVER_EDGES, "_batch_id", "BIGINT"),
        (ss.SILVER_TXNS, "_stream_id", "STRING"),
        (ss.SILVER_EDGES, "_stream_id", "STRING"),
        (ss.SILVER_STATEMENTS, "_batch_id", "BIGINT"),
        (ss.SILVER_STATEMENTS, "_stream_id", "STRING"),
        (ss.SILVER_TXNS, "ingest_ts", "TIMESTAMP"),
        (ss.SILVER_ACCOUNTS, "last_entry_seq", "BIGINT"),
        (ss.SILVER_ACCOUNTS, "last_book_ts", "TIMESTAMP"),
        (ss.SILVER_PROFILES, "_m2", "DOUBLE"),
        (ss.SILVER_PROFILES, "_first_out_ts", "TIMESTAMP"),
        (ss.SILVER_PROFILES, "_last_out_ts", "TIMESTAMP"),
        (ss.SILVER_PROFILES, "_stream_id", "STRING"),
        (ss.SILVER_PROFILES, "_batch_id", "BIGINT"),
    ):
        ensure_column(spark, f"{catalog}.{table}", column, sql_type)
    for table, columns in (
        (ss.SILVER_ENTITIES, ss.KYC_ENTITY_COLUMNS),
        (ss.SILVER_ACCOUNTS, ss.KYC_ACCOUNT_COLUMNS),
    ):
        for column, sql_type in columns:
            ensure_column(spark, f"{catalog}.{table}", column, sql_type.upper())

    ensure_partition_transform(
        spark, f"{catalog}.{ss.SILVER_TXNS}", "days(txn_timestamp)", "months(txn_timestamp)"
    )
    ensure_partition_transform(
        spark, f"{catalog}.{ss.SILVER_STATEMENTS}", "days(book_ts)", "months(book_ts)"
    )
    for table in (ss.SILVER_ENTITIES, ss.SILVER_ACCOUNTS, ss.SILVER_STATEMENTS, ss.SILVER_PROFILES):
        apply_silver_write_mode(spark, f"{catalog}.{table}", ss.SILVER_WRITE_MODE)


def clear(spark, ss):
    """Empty every silver table this stage writes. Tables the first iteration
    finds populated hold an earlier run's rows."""
    for attr in SILVER_TABLES:
        spark.sql(f"DELETE FROM {ss.CATALOG}.{getattr(ss, attr)}")
    log("Iteration 1: silver tables cleared")


def check_history(spark, ss, k, sid):
    """Iteration *k* appends to the history iteration *k* - 1 sealed under *sid*."""
    versions = f"{ss.CATALOG}.{ss.SILVER_BATCH_VERSIONS}"
    sealed = spark.sql(
        f"SELECT 1 FROM {versions} WHERE stream_id = '{sid}' AND batch_id = {int(k) - 1} LIMIT 1"
    ).collect()
    check(
        sealed,
        f"iteration {int(k) - 1} is not sealed in {versions} under stream {sid}; "
        f"silver does not hold the history iteration {k} appends to",
    )


def merge_slices(spark, ss, frame, k, sid):
    """The stream's per-batch handler on *frame* as batch *k* of stream *sid*,
    with the local properties a micro-batch thread carries. Returns the number
    of silver transactions it wrote."""
    context = spark.sparkContext
    context.setLocalProperty(QUERY_ID, sid)
    context.setLocalProperty(BATCH_ID, str(int(k)))
    try:
        written, _late = ss._merge_batch(frame, int(k))
    finally:
        context.setLocalProperty(QUERY_ID, None)
        context.setLocalProperty(BATCH_ID, None)
    return int(written or 0)


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lb-silver-build-financial").getOrCreate()
    # The stream pins the session time zone the same way: a day boundary is
    # in UTC whichever executor computes it.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    start = time.time()

    import silver_stream_financial as ss

    run = run_id()
    k = iteration()
    wanted = slices()
    sid = stream_id(run)
    log("=" * 60)
    log(f"Loop silver (financial): iteration {k}, slices {wanted}, stream {sid}")
    log("=" * 60)

    bootstrap(spark, ss)
    if k == 1:
        clear(spark, ss)
    else:
        check_history(spark, ss, k, sid)

    frame, bronze_bytes = read_slices(spark, wanted)
    written = merge_slices(spark, ss, frame, k, sid)
    check(written > 0, f"slices {wanted} hold no transactions")

    elapsed = time.time() - start
    catalog = ss.CATALOG
    silver_rows, _ = iceberg_table_stats(spark, f"{catalog}.{ss.SILVER_TXNS}")
    log(f"Loop silver complete in {elapsed:.1f}s: {written:,} rows appended, {silver_rows:,} held")
    # Row counts from table metadata, as the batch build reports them. Only
    # the append-only tables are counted: a merge-on-read table's data files
    # also hold its rows a position delete removed.
    log_job_metrics(
        "silver-build",
        input_size_gb=bronze_bytes / 1024**3,
        input_rows=written,
        output_rows=silver_rows,
        elapsed_seconds=elapsed,
        silver_transactions_rows=silver_rows,
        silver_edges_rows=iceberg_table_stats(spark, f"{catalog}.{ss.SILVER_EDGES}")[0],
    )
    assert_progress(written, "silver-build")


if __name__ == "__main__":
    main()
