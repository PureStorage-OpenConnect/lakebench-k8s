"""Loop tag: pin the silver and gold tables an iteration finished with.

Runs after an iteration's last writer (gold-finalize) and before maintenance,
which expires every snapshot nothing references. Each silver and gold table of
the pipeline gets the tag ``lbl_<run>_<hash>_c<k>`` at its current snapshot, so
later iterations can read the evidence of this one however many maintenance
rounds pass. The tag keeps its snapshot for 30 days as a backstop; the run's
cleanup drops them all.

On the first iteration every ``lbl_`` tag already on those tables is dropped
first: an interrupted earlier run leaves them behind.

Events (``[loop] <json>``, one per table, then one for the period):
  tag     table, snapshot_id, committed_at, total_records
  period  min_ts, max_ts of silver transactions at the tag

A table the pipeline did not write, or has not written to, is logged and left
untagged.

Contracts: silver transactions and gold alerts are tagged, the history has
rows, and the transactions have timestamps; otherwise the app fails with the
reason.
"""

import time

from common import log, set_utc_session
from loop_common import (
    catalog,
    check,
    drop_loop_tags,
    emit,
    iteration,
    key_tables,
    loop_tags,
    pipeline_tables,
    read_at_tag,
    refs_of,
    table_present,
    tag_name,
)

STAGE = "tag"
RETAIN = "30 DAYS"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"


def _main_snapshot(spark, table):
    """``(snapshot_id, committed_at, total_records)`` of the table's current
    snapshot, or None when it has none (a table nothing has written to)."""
    main = [sid for name, _, sid in refs_of(spark, table) if name == "main"]
    if not main or main[0] is None:
        return None
    rows = spark.sql(
        f'SELECT date_format(committed_at, "{TS_FORMAT}") AS committed_at, '
        f"summary['total-records'] AS total_records FROM {catalog()}.{table}.snapshots "
        f"WHERE snapshot_id = {int(main[0])}"
    ).collect()
    check(rows, f"{table}: snapshot {main[0]} is not in its history")
    total = rows[0]["total_records"]
    return int(main[0]), rows[0]["committed_at"], int(total) if total is not None else None


def _period(spark, table, tag):
    """First and last transaction time of *table* at *tag*, as UTC ISO text."""
    from pyspark.sql import functions as F

    snapshot = read_at_tag(spark, f"{catalog()}.{table}", tag)
    row = snapshot.agg(
        F.date_format(F.min("txn_timestamp"), TS_FORMAT).alias("lo"),
        F.date_format(F.max("txn_timestamp"), TS_FORMAT).alias("hi"),
    ).collect()[0]
    return row["lo"], row["hi"]


def tag_tables(spark, k):
    """Tag every pipeline table of iteration *k*; returns
    ``{table: (snapshot_id, total_records)}`` of the tables tagged."""
    tag = tag_name(k)
    tables = [t for t in pipeline_tables() if table_present(spark, t)]
    tagged = {}
    for table in pipeline_tables():
        if table not in tables:
            log(f"{table} does not exist; not tagged")
    for table in tables:
        snapshot = _main_snapshot(spark, table)
        if snapshot is None:
            log(f"{table} has no snapshot; not tagged")
            continue
        snapshot_id, committed_at, total = snapshot
        spark.sql(
            f"ALTER TABLE {catalog()}.{table} CREATE OR REPLACE TAG {tag} "
            f"AS OF VERSION {snapshot_id} RETAIN {RETAIN}"
        )
        check(tag in loop_tags(spark, table), f"{table}: tag {tag} was not created")
        event = {
            "event": "tag",
            "stage": STAGE,
            "k": k,
            "table": table,
            "snapshot_id": snapshot_id,
            "committed_at": committed_at,
            "total_records": total,
        }
        if total is None:
            event["reason"] = "the snapshot summary has no total-records"
        emit(event)
        tagged[table] = (snapshot_id, total)
    return tagged


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lb-loop-tag").getOrCreate()
    set_utc_session(spark)
    start = time.time()
    k = iteration()
    log(f"Loop tag: iteration {k}, tag {tag_name(k)}")

    if k == 1:
        for table in pipeline_tables():
            if table_present(spark, table):
                dropped = drop_loop_tags(spark, table)
                if dropped:
                    log(f"Dropped {len(dropped)} leftover loop tag(s) on {table}")

    tagged = tag_tables(spark, k)
    keys = key_tables()
    for table in keys.values():
        check(table in tagged, f"{table} was not tagged")

    history = keys["LB_FINANCIAL_SILVER_TRANSACTIONS"]
    check(tagged[history][1], f"{history} has no rows to tag")
    lo, hi = _period(spark, history, tag_name(k))
    check(lo and hi, f"{history} has no transaction timestamps")
    emit({"event": "period", "stage": STAGE, "k": k, "min_ts": lo, "max_ts": hi})
    log(f"Tagged {len(tagged)} tables in {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
