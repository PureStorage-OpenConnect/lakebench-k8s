"""``common.quiet_task_logs`` raises the driver's TaskSetManager logger to
WARN and leaves every other logger as it was.

At INFO, TaskSetManager writes two lines per task, which is nearly all of a
long-running stream driver's log.
"""

from __future__ import annotations

import pytest

pytest.importorskip("pyspark")


def _level(spark, name):
    jvm = spark._jvm
    return str(jvm.org.apache.logging.log4j.LogManager.getLogger(name).getLevel())


def test_task_set_manager_logs_at_warn(spark, load_script):
    quiet_task_logs = load_script("common").quiet_task_logs
    other = "org.apache.spark.sql.execution.streaming.MicroBatchExecution"
    before = _level(spark, other)
    quiet_task_logs(spark)
    assert _level(spark, "org.apache.spark.scheduler.TaskSetManager") == "WARN"
    assert _level(spark, other) == before
