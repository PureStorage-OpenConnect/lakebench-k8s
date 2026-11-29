"""Loop cleanup: drop what a loop run pinned, once the run is over.

Drops every ``lbl_`` tag on the silver and gold tables of the pipeline, runs
the expire statement once at a zero threshold so the snapshots only the tags
held are released, and deletes the run's scratch prefix under ``_ml_loop/``.
It runs after the run's last measurement, or after a failed iteration, so the
tables are left as a batch run leaves them.

Contract: no ``lbl_`` tag is left on any table; otherwise the app fails with
the tables that still have one.
"""

import time

from common import _delete_uri, log, set_utc_session
from loop_common import (
    catalog,
    check,
    drop_loop_tags,
    loop_tags,
    pipeline_tables,
    scratch_uri,
    table_present,
)

try:
    from lakebench.modules.table_formats.iceberg.maintenance import build_maintenance_sql
except ImportError:  # the pod ships the module flat
    from maintenance import build_maintenance_sql  # type: ignore[import-not-found,no-redef]

EXPIRE_THRESHOLD = "0s"


def expire_statement(table):
    """The expire statement of the maintenance builder, at a zero threshold.
    The builder's second statement (orphan files) is not run."""
    return build_maintenance_sql("spark-thrift", catalog(), table, EXPIRE_THRESHOLD)[0]


def cleanup(spark):
    """Returns ``(tags dropped, tables expired)``."""
    tables = [t for t in pipeline_tables() if table_present(spark, t)]
    dropped = 0
    for table in tables:
        names = drop_loop_tags(spark, table)
        dropped += len(names)
        if names:
            log(f"Dropped {len(names)} loop tag(s) on {table}")
    for table in tables:
        spark.sql(expire_statement(table))
    _delete_uri(spark, scratch_uri(), "loop-cleanup")
    left = {t: loop_tags(spark, t) for t in tables}
    left = {t: names for t, names in left.items() if names}
    check(not left, "loop tags remain on " + ", ".join(sorted(left)))
    return dropped, len(tables)


def main():
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("lb-loop-cleanup").getOrCreate()
    set_utc_session(spark)
    start = time.time()
    dropped, expired = cleanup(spark)
    log(
        f"Loop cleanup: dropped {dropped} tag(s), expired snapshots on {expired} tables "
        f"in {time.time() - start:.1f}s"
    )


if __name__ == "__main__":
    main()
