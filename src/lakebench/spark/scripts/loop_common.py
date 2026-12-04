"""Shared helpers of the loop's Spark apps.

A loop run repeats the AML pipeline over a corpus that grows each iteration.
Its own apps (tagging an iteration's tables, dropping the tags at the end)
share the names, tag spelling and contracts here. Every app reads its place in
the run from the environment the CLI sets:

  LB_LOOP_RUN_ID      the run id, without the iteration suffix
  LB_LOOP_ITERATION   the iteration, 1-based
  LB_LOOP_CONFIG_JSON the loop settings, as JSON
  LB_LOOP_RUN_DIR     s3a://<gold>/_ml_loop/runs/<run>/
  LB_LOOP_TAG_PREFIX  lbl_<run>_<hash>_c

This module imports no pyspark at load, so the CLI can import it for the tag
prefix; the helpers that need a session import what they use inside.

A contract that fails raises :class:`LoopContractError`. The driver exits
non-zero with the reason on its last log line, which the stage reports.
"""

import json
import os
import re
from hashlib import sha256

#: Loop tables live in this namespace, under ``<gold>/_ml_loop/tables/``.
LOOP_NAMESPACE = "loops"
LOOP_ROOT = "_ml_loop"

#: The loop table the ML detect app writes, one score per customer and month,
#: and the name gold-finalize is handed it by (``namespace.table``).
ML_SCORES = "ml_scores"
ML_SCORES_TABLE = f"{LOOP_NAMESPACE}.{ML_SCORES}"

#: Days of transactions the loop's own jobs read before a month: the longest
#: feature window (395 days) plus the 14 days a feature looks back.
LOOKBACK_DAYS = 410

#: The loop's model: boosting rounds and tree depth of the gradient-boosted
#: classifier, the scorable months a challenger trains on, and the margin in
#: average precision a challenger must beat production by to replace it.
GBT_MAX_ITER = 50
GBT_MAX_DEPTH = 5
TRAIN_MONTHS = 12
PROMOTE_MARGIN = 0.01

#: Seed of every hash selection and of the model when the loop config has none.
DEFAULT_SEED = 7

#: The rule id the loop's ML alerts carry.
ML_RULE = "ML1_model"

#: Columns that hold the planted answer or the simulated analyst's hidden
#: truth. A loop decision never reads them.
TRUTH_COLUMNS = frozenset({"simulated_truth", "analyst_correct", "qa_disposition", "qa_disagrees"})

EVENT_PREFIX = "[loop] "

_RUN_CHARS = re.compile(r"[^a-z0-9_]")
_RUN_LIMIT = 96


class LoopContractError(RuntimeError):
    """A loop app's contract failed; the message is the reason."""


def check(condition, reason):
    """Fail the app with *reason* unless *condition* holds."""
    if not condition:
        raise LoopContractError(reason)


def env(name, default=None):
    """An environment variable; the app fails when it is unset with no default."""
    value = os.environ.get(name, default)
    check(value is not None, f"{name} is not set")
    return value


def run_id():
    return env("LB_LOOP_RUN_ID")


def iteration():
    return int(env("LB_LOOP_ITERATION"))


def loop_config():
    """The loop settings of the run."""
    return json.loads(os.environ.get("LB_LOOP_CONFIG_JSON") or "{}")


def catalog():
    return env("LB_ICEBERG_CATALOG", os.environ.get("CATALOG_NAME") or "lakehouse")


def loop_seed():
    """The loop's ``seed`` setting."""
    return int(loop_config().get("seed", DEFAULT_SEED))


def emit(event):
    """Print one event as ``[loop] <compact json>``. The record builder reads
    these lines from the driver log; *event* carries ``event``, ``stage`` and
    ``k``."""
    print(EVENT_PREFIX + json.dumps(event, separators=(",", ":"), default=str), flush=True)


def tag_prefix(run):
    """``lbl_<run>_<hash>_c``: the run id lowercased with every character
    outside ``[a-z0-9_]`` replaced by ``_`` and cut at 96, then the first
    8 hex digits of the sha256 of the raw run id, then ``_c``. The hash keeps
    two run ids that spell alike apart."""
    slug = _RUN_CHARS.sub("_", run.lower())[:_RUN_LIMIT]
    digest = sha256(run.encode("utf-8")).hexdigest()[:8]
    return f"lbl_{slug}_{digest}_c"


def tag_name(k, run=None):
    """The tag every table of iteration *k* carries."""
    return f"{tag_prefix(run or run_id())}{k}"


def scratch_uri():
    """Where this run's scratch files go (deleted at the end). It sits beside
    the run directory, under the ``_ml_loop`` prefix gold figures leave out."""
    run_dir = env("LB_LOOP_RUN_DIR")
    root = run_dir.rstrip("/").rsplit("/runs/", 1)[0]
    return f"{root}/scratch/{run_id()}/"


# The tables the batch AML pipeline writes in silver and gold, by the env var
# the pipeline's stage scripts read the name from, and the name they use when
# it is unset.
_PIPELINE_TABLES = (
    ("LB_FINANCIAL_SILVER_TRANSACTIONS", "silver.transactions"),
    ("LB_FINANCIAL_SILVER_ENTITIES", "silver.entities"),
    ("LB_FINANCIAL_SILVER_ACCOUNTS", "silver.accounts"),
    ("LB_FINANCIAL_SILVER_STATEMENTS", "silver.account_statements"),
    ("LB_FINANCIAL_SILVER_EDGES", "silver.counterparty_edges"),
    ("LB_FINANCIAL_SILVER_PROFILES", "silver.entity_profiles"),
    ("LB_FINANCIAL_SILVER_BATCH_VERSIONS", "silver.silver_batch_versions"),
    ("LB_FINANCIAL_GOLD_ALERTS", "gold.alerts"),
    ("LB_FINANCIAL_GOLD_RISK_SCORES", "gold.risk_scores"),
    ("LB_FINANCIAL_GOLD_CLUSTERS", "gold.entity_clusters"),
    ("LB_FINANCIAL_GOLD_DASHBOARDS", "gold.daily_dashboards"),
    ("LB_FINANCIAL_GOLD_DETECTION_STATUS", "gold.detection_status"),
    ("LB_FINANCIAL_GOLD_TM_RECONCILIATION", "gold.tm_reconciliation"),
    ("LB_FINANCIAL_GOLD_SCENARIO_COVERAGE", "gold.scenario_coverage"),
    ("LB_FINANCIAL_GOLD_ALERT_DISPOSITIONS", "gold.alert_dispositions"),
    ("LB_FINANCIAL_GOLD_CASES", "gold.cases"),
)

#: The tables a loop must tag: the periods and the history size come from the
#: first, and the alerts every later read compares against from the second.
KEY_TABLES = ("LB_FINANCIAL_SILVER_TRANSACTIONS", "LB_FINANCIAL_GOLD_ALERTS")


def pipeline_table(env_name):
    """The configured name of the pipeline table whose env var is *env_name*."""
    return os.environ.get(env_name) or dict(_PIPELINE_TABLES)[env_name]


def pipeline_tables():
    """``namespace.table`` of every silver and gold table the pipeline writes."""
    return [os.environ.get(name) or default for name, default in _PIPELINE_TABLES]


def key_tables():
    """The silver transactions and gold alerts tables, by their configured names."""
    defaults = dict(_PIPELINE_TABLES)
    return {name: os.environ.get(name) or defaults[name] for name in KEY_TABLES}


def loop_table(name):
    """Fully qualified name of a loop table."""
    return f"{catalog()}.{LOOP_NAMESPACE}.{name}"


def ensure_loop_namespace(spark):
    """Create the loop namespace at ``<gold>/_ml_loop/tables/``, or without a
    location where the catalog refuses one (Polaris derives it)."""
    from common import create_namespace

    gold = env("GOLD_BUCKET")
    return create_namespace(spark, catalog(), LOOP_NAMESPACE, f"s3a://{gold}/{LOOP_ROOT}/tables/")


def recreate(spark, name, ddl):
    """Create loop table *name* from *ddl*. On iteration 1 the table of an
    earlier run is dropped first (PURGE where the catalog allows it, a plain
    DROP where it refuses, as Polaris does)."""
    fq = loop_table(name)
    if iteration() == 1:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {fq} PURGE")
        except Exception:  # noqa: BLE001 -- Polaris refuses PURGE
            spark.sql(f"DROP TABLE IF EXISTS {fq}")
    spark.sql(ddl)
    return fq


def read_at_tag(spark, table, tag):
    """*table* as of *tag*. The tag is read as a version name; the reader
    option form is no longer supported."""
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF '{tag}'")


def lookback(txns, month_start):
    """The transactions of the lookback window before *month_start* (a date or
    ``YYYY-MM-DD``): ``txn_timestamp`` at or after it minus ``LOOKBACK_DAYS``."""
    from pyspark.sql import functions as F

    start = F.date_sub(F.to_date(F.lit(str(month_start))), LOOKBACK_DAYS)
    return txns.where(F.col("txn_timestamp") >= start)


def pick(df, n, *keys, seed=None):
    """*n* rows of *df* chosen by ``ORDER BY xxhash64(seed, *keys)``: the same
    rows on every run, whatever the partitioning. The seed is the loop's
    ``seed`` setting."""
    from pyspark.sql import functions as F

    if seed is None:
        seed = loop_seed()
    cols = [F.col(k) if isinstance(k, str) else k for k in keys]
    return df.orderBy(F.xxhash64(F.lit(seed), *cols), *cols).limit(n)


def allowed_columns(df, allow):
    """*df* projected to the columns in *allow*, failing when one of them is a
    truth column or when the plan still reads one (a view or an earlier
    projection that carries it)."""
    banned = sorted(set(allow) & TRUTH_COLUMNS)
    check(not banned, f"truth column read: {', '.join(banned)}")
    out = df.select(*allow)
    plan = out._jdf.queryExecution().optimizedPlan().toString()
    read = sorted(c for c in TRUTH_COLUMNS if re.search(rf"\b{c}#\d+", plan))
    check(not read, f"truth column read: {', '.join(read)}")
    return out


def refs_of(spark, table):
    """``(name, type, snapshot_id)`` of every ref of *table* (Iceberg ``refs``)."""
    rows = spark.sql(f"SELECT name, type, snapshot_id FROM {catalog()}.{table}.refs").collect()
    return [(r["name"], r["type"], r["snapshot_id"]) for r in rows]


def loop_tags(spark, table):
    """The names of the loop tags on *table*: tags whose name starts ``lbl_``."""
    return sorted(n for n, t, _ in refs_of(spark, table) if t == "TAG" and n.startswith("lbl_"))


def table_present(spark, table):
    from common import table_exists

    return table_exists(spark, f"{catalog()}.{table}")


def drop_loop_tags(spark, table):
    """Drop every loop tag of *table*; returns the names dropped."""
    names = loop_tags(spark, table)
    for name in names:
        spark.sql(f"ALTER TABLE {catalog()}.{table} DROP TAG {name}")
    return names
