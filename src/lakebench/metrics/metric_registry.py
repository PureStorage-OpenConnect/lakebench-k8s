"""One source of metric metadata: unit, direction, band, modes, workloads
and Lakebench caps a metric depends on.

Readers: the HTML
report's "higher is better" hints (``direction_hint``), and the collector's
``score_descriptions``. Still outside it: the QpH query-set check and
its "capped" rendering. A score emitted
with no entry fails ``tests/test_metric_registry.py``.

``band`` decides who uses a metric:

- ``performance``: a rate or a time; feeds deltas.
- ``correctness``: exact (``scale_ratio``, best at 1.0).
- ``guard``: a range the run must sit in (``ingest_ratio``).
- ``diagnostic``, ``config_bound``, ``label`` and ``result``: shown, never
  directional. ``config_bound`` follows a configured value (a continuous
  stream stage runs for the whole window); ``result`` is a workload result
  (AML recall, false positives), never a directional delta.

``direction`` is ``higher``, ``lower``, ``target`` (best at a value, never
a winner direction) or ``none``. A metric is directional, so a delta in it
can be better or worse, only when its band is ``performance`` and its
direction is ``higher`` or ``lower``.

``cap_dependence`` lists the bound kinds (``limits.bound_kinds``; ``*``
matches any job type, and ``{job}`` the job type of the stage a key names)
that, when they
bound a run, bound this metric: it is then capped, not infrastructure
performance. ``capped_by`` takes the trickle, which is not a bound kind, as
``extra``.

Some keys mean different things by mode (a continuous stream stage's
seconds are the window length; continuous core-hours scale with it): they
have one entry per mode, and ``lookup`` takes the run's mode. ``lookup``
refuses ``mode=None`` for a key whose unit, direction or band differs by
mode (``ModeRequired``), and answers it with every mode's caps when only the
caps differ.
"""

from __future__ import annotations

import fnmatch
import re
from collections.abc import Iterable
from dataclasses import dataclass, replace
from typing import Literal

# BOUND_TRICKLE is not a bound kind; a reader passes it to ``capped_by`` as
# ``extra`` when ``bounds.trickle_bound`` holds.
from lakebench.metrics.bounds import (
    BOUND_AUTOSIZE,
    BOUND_EXECUTOR_BUDGET,
    BOUND_EXECUTOR_CAP,
    BOUND_EXECUTOR_OVERRIDE,
    BOUND_MAINTENANCE,
    BOUND_RULE_CAP,
    BOUND_TM_ALERTS,
    BOUND_TRICKLE,
)

Direction = Literal["higher", "lower", "target", "none"]
Band = Literal[
    "performance", "correctness", "guard", "diagnostic", "config_bound", "result", "label"
]

#: The units a metric may carry.
UNITS = frozenset(
    {
        "s",
        "ms",
        "rows/s",
        "rows",
        # Pace: seconds per million rows.
        "s/M rows",
        # A cost per GiB of silver's current data (the loop's curves).
        "s/GiB",
        "bytes/GiB",
        "GiB/s",
        "GiB",
        "MB",
        "MB/s",
        "QpH",
        "ratio",
        "count",
        "pct",
        "bool",
        "text",
        "core-h",
        "GiB/core-h",
        "cpu-h/TB",
        # A dict or list of figures (shown, never a delta).
        "struct",
    }
)

BATCH = "batch"
CONTINUOUS = "sustained"
#: A loop run is a sequence of batch pipeline passes, so every batch metric
#: reads the same in it.
LOOP = "loop"
_BATCH = frozenset({BATCH, LOOP})
_CONT = frozenset({CONTINUOUS})
_BOTH = frozenset({BATCH, CONTINUOUS, LOOP})
_ALL_WL = frozenset({"customer360", "financial"})
_AML = frozenset({"financial"})
_LOOP = frozenset({LOOP})

#: Caps on batch pipeline times, throughput and compute: executor counts
#: (cap, budget, a binding override), auto-sizing, and AML rule and TM caps (a skipped rule makes gold faster).
_PIPELINE_CAPS = (
    BOUND_EXECUTOR_CAP,
    BOUND_EXECUTOR_BUDGET,
    BOUND_EXECUTOR_OVERRIDE,
    BOUND_AUTOSIZE,
    BOUND_RULE_CAP,
    BOUND_TM_ALERTS,
)
#: Caps on continuous latencies (freshness, time to detect) and compute:
#: executor counts and auto-sizing. The trickle bounds intake, so it caps the
#: throughputs only (``_INTAKE_CAPS``).
_STREAM_CAPS = (
    BOUND_EXECUTOR_CAP,
    BOUND_EXECUTOR_BUDGET,
    BOUND_EXECUTOR_OVERRIDE,
    BOUND_AUTOSIZE,
)
_INTAKE_CAPS = (*_STREAM_CAPS, BOUND_TRICKLE)
_AML_CAPS = (BOUND_RULE_CAP, BOUND_TM_ALERTS)


@dataclass(frozen=True)
class MetricMeta:
    id: str
    unit: str
    direction: Direction
    band: Band
    modes: frozenset[str]
    workloads: frozenset[str]
    cap_dependence: tuple[str, ...] = ()
    guard_range: tuple[float, float] | None = None
    #: ``ml_loop`` metrics are assessed only between equal loop groups.
    group: Literal["pipeline", "ml_loop"] = "pipeline"
    #: ``scores``: emitted under ``pipeline_benchmark.scores`` (and listed in
    #: ``score_descriptions``); ``derived``: computed from elsewhere in the
    #: record; ``ml_loop``: in the record's
    #: ``ml_loop`` block.
    source: Literal["scores", "derived", "ml_loop"] = "scores"
    #: A median over in-stream rounds: when the rounds executed different
    #: query sets (``scores.composite_qph_basis.blended``) the number blends
    #: them and is not assessed between runs.
    blended_by_rounds: bool = False
    description: str = ""

    @property
    def directional(self) -> bool:
        """Whether a delta in this metric has a better side."""
        return self.band == "performance" and self.direction in ("higher", "lower")


_ENTRIES: tuple[MetricMeta, ...] = (
    MetricMeta(
        "total_core_hours",
        "core-h",
        "lower",
        "performance",
        _BATCH,
        _ALL_WL,
        _PIPELINE_CAPS,
        description="Core-hours of requested Spark executor compute: executor_count x cores x stage seconds / 3600, summed over the bronze, silver and gold jobs. Requested, not used; drivers, datagen, the query engine and maintenance are not counted",
    ),
    MetricMeta(
        "total_core_hours",
        "core-h",
        "none",
        "config_bound",
        _CONT,
        _ALL_WL,
        _STREAM_CAPS,
        description="Core-hours of requested Spark executor compute for the streams: executor_count x cores x window seconds / 3600. Follows the configured window, so not a performance figure; drivers, datagen, the query engine and maintenance are not counted",
    ),
    MetricMeta(
        "compute_efficiency_gb_per_core_hour",
        "GiB/core-h",
        "higher",
        "performance",
        _BATCH,
        _ALL_WL,
        _PIPELINE_CAPS,
        description="total_data_processed_gb per total_core_hours (GiB per requested executor core-hour; higher is better)",
    ),
    MetricMeta(
        "compute_efficiency_gb_per_core_hour",
        "GiB/core-h",
        "higher",
        "performance",
        _CONT,
        _ALL_WL,
        _INTAKE_CAPS,
        description="total_data_processed_gb per total_core_hours (GiB per requested executor core-hour; higher is better)",
    ),
    MetricMeta(
        "total_data_processed_gb",
        "GiB",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Sum of the stages' input bytes in GiB. Batch: what each job reported reading (bronze the raw files, silver the bronze input, gold silver's current snapshot); a stage that reported none adds nothing. Continuous: bronze and silver window rows x datagen's raw bytes per row; gold's re-reads of silver are not counted. Never a bucket listing",
    ),
    MetricMeta(
        "pipeline_throughput_gb_per_second",
        "GiB/s",
        "higher",
        "performance",
        _BATCH,
        _ALL_WL,
        _PIPELINE_CAPS,
        description="total_data_processed_gb / time_to_value_seconds, in GiB/s (higher is better)",
    ),
    MetricMeta(
        "pipeline_throughput_gb_per_second",
        "GiB/s",
        "higher",
        "performance",
        _CONT,
        _ALL_WL,
        _INTAKE_CAPS,
        description="total_data_processed_gb / window seconds, in GiB/s (higher is better)",
    ),
    MetricMeta(
        "total_elapsed_seconds",
        "s",
        "lower",
        "performance",
        _BATCH,
        _ALL_WL,
        _PIPELINE_CAPS,
        description="The run's wall clock, start to end: datagen, the stages and the gaps between them, maintenance and the benchmark. time_to_value_seconds is the pipeline's own time",
    ),
    MetricMeta(
        "total_elapsed_seconds",
        "s",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="The run's wall clock, start to end: datagen, the stages and the gaps between them, maintenance and the benchmark. time_to_value_seconds is the pipeline's own time",
    ),
    MetricMeta(
        "composite_qph",
        "QpH",
        "higher",
        "performance",
        _BATCH,
        _ALL_WL,
        (BOUND_MAINTENANCE, *_AML_CAPS),
        description="Queries per Hour -- median of in-stream rounds or single benchmark (higher is better)",
    ),
    MetricMeta(
        "composite_qph",
        "QpH",
        "higher",
        "performance",
        _CONT,
        _ALL_WL,
        _AML_CAPS,
        blended_by_rounds=True,
        description="Queries per Hour -- median of the in-stream rounds with a QpH, or the single post-stream benchmark (higher is better). AML: over the rounds that ran the fixed full query set only (composite_qph_basis.composite_set); the smaller set's rounds are in composite_qph_by_set",
    ),
    MetricMeta(
        "composite_qph_rounds",
        "count",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Continuous. In-stream benchmark rounds whose median is composite_qph (rounds with a QpH; AML: those that ran the fixed full set); 0 means composite_qph is the single post-stream benchmark. Runs with different counts are not like-for-like",
    ),
    MetricMeta(
        "composite_qph_basis",
        "struct",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Continuous. Whether composite_qph blends in-stream rounds that executed different query sets (blended), the rounds per executed query set id (sets), and the one set it is over when the rounds ran the AML fixed full set beside a smaller one (composite_set); 'not_recorded' for rounds that did not record their executed set",
    ),
    MetricMeta(
        "composite_qph_by_set",
        "struct",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Continuous. Median in-stream QpH per executed query set id",
    ),
    MetricMeta(
        "data_freshness_seconds",
        "s",
        "lower",
        "performance",
        _CONT,
        _ALL_WL,
        (*_STREAM_CAPS, *_AML_CAPS),
        description="Primary freshness score. The largest gold freshness sampled at a refresh inside the window, in seconds (lower is better). Sampled when a refresh completes, the freshest point of its cycle: readers see data up to one refresh interval older (limits.trigger_bound)",
    ),
    MetricMeta(
        "sustained_throughput_rps",
        "rows/s",
        "higher",
        "performance",
        _CONT,
        _ALL_WL,
        _INTAKE_CAPS,
        description="Rows bronze ingested inside the measurement window per second of the window that data was arriving (arrival_seconds), higher is better. Rows ingested before the window opened are not counted. When intake_limit is trickle_rate this is the configured offered load, not a capacity",
    ),
    MetricMeta(
        "window_seconds",
        "s",
        "none",
        "config_bound",
        _CONT,
        _ALL_WL,
        (),
        description="Length of the measurement window: from the moment every stream's driver was running, run_duration seconds",
    ),
    MetricMeta(
        "arrival_seconds",
        "s",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Seconds of the window data was still arriving at bronze: the whole window while corpus was left, else until one bronze trigger after its last write inside the window",
    ),
    MetricMeta(
        "window_arrival_fraction",
        "ratio",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="arrival_seconds / window_seconds. Below 1 the corpus ran out inside the window; the window after that measured an idle pipeline",
    ),
    MetricMeta(
        "pre_window_rows",
        "rows",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Rows bronze ingested before the window opened (a stream that started while another waited to submit). Not part of any window score",
    ),
    MetricMeta(
        "ingest_ratio",
        "ratio",
        "target",
        "guard",
        _CONT,
        _ALL_WL,
        (),
        guard_range=(0.95, 1.05),
        description="An estimate: bronze rows ingested by the window's end / released_rows, itself a mean-rate estimate (the trickle: max_files_per_trigger files per bronze trigger since bronze's first write, at the corpus's mean rows per file, capped at the corpus; the run's continuous datagen: the rows it had written one bronze trigger before the window's end, at its mean rate). 1.0 = bronze kept up with what arrived; a little above 1 is the estimate's error, not extra rows. Falls back to corpus_ingest_ratio when released_rows is unknown",
    ),
    MetricMeta(
        "corpus_ingest_ratio",
        "ratio",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Bronze rows ingested by the window's end / datagen rows produced: the share of the whole corpus taken. Below 1 on a default run, whose trickle is sized to outlast the window",
    ),
    MetricMeta(
        "released_rows",
        "rows",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Rows available to bronze by the window's end (ingest_ratio's denominator): with the trickle, the files it had released; with the run's continuous datagen, the rows datagen had written one bronze trigger before the window's end, at its mean rate. Null when unknown",
    ),
    MetricMeta(
        "backlog_rows",
        "rows",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Rows the run's continuous datagen wrote by the window's end that bronze had not taken. datagen_ahead is true when bronze is under 0.95 of released_rows; then, with intake_limit bronze_capacity, the paces are the pipeline's capacity",
    ),
    MetricMeta(
        "datagen_ahead",
        "bool",
        "none",
        "label",
        _CONT,
        _ALL_WL,
        (),
        description="True when the run's continuous datagen left a backlog at the window's end (bronze under 0.95 of released_rows); False when bronze took about every row datagen wrote, so the paces are datagen's rate, not the pipeline's capacity",
    ),
    MetricMeta(
        "pace_seconds_per_million_rows",
        "s/M rows",
        "lower",
        "performance",
        _CONT,
        _ALL_WL,
        _INTAKE_CAPS,
        description="End-to-end pace: window seconds per million rows silver took in inside the window, a batch straddling the window's start or end counted by the share of its run time inside it; lower is better. A capacity only when datagen_ahead is true and intake_limit is bronze_capacity; gold's lag behind silver is data_freshness_seconds",
    ),
    MetricMeta(
        "bronze_pace_seconds_per_million_rows",
        "s/M rows",
        "lower",
        "performance",
        _CONT,
        _ALL_WL,
        _INTAKE_CAPS,
        description="Bronze pace: window seconds per million rows bronze ingested inside the window, lower is better. A capacity only when datagen_ahead is true and intake_limit is bronze_capacity",
    ),
    MetricMeta(
        "stage_latency_profile",
        "struct",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Average micro-batch processing time per stage {bronze_ms, silver_ms, gold_ms} in ms",
    ),
    MetricMeta(
        "pipeline_saturated",
        "bool",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="True when ingest_ratio < 0.95: bronze fell behind the rows the trickle released. False when intake_limit is trickle_rate: the configured trickle, not the pipeline, bounded intake",
    ),
    MetricMeta(
        "bronze_log_incomplete",
        "bool",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="True when the bronze driver log had a batch gap over the tolerance (kubectl logs -f severed at the kubelet idle timeout), so ingest_ratio is not scored from a truncated row count rather than reported as a false shortfall",
    ),
    MetricMeta(
        "ingest_ratio_unscored_reason",
        "text",
        "none",
        "label",
        _CONT,
        _ALL_WL,
        (),
        description="Why ingest_ratio was not scored (e.g. the bronze driver log was incomplete), when bronze_log_incomplete is true",
    ),
    MetricMeta(
        "intake_limit",
        "text",
        "none",
        "label",
        _CONT,
        _ALL_WL,
        (),
        description="What bounded intake when ingest_ratio < 0.95: bronze_capacity (bronze busy for most of the window; sustained_throughput_rps is its capacity), trickle_rate (bronze ran a micro-batch on nearly every trigger, each inside the trigger, with corpus left: the configured max_files_per_trigger per trigger bounded intake and the pipeline kept pace), below_bronze_capacity (bronze had idle time without that pattern: a late start or a stall), none (kept up: ingest_ratio >= 0.95). Whether the trickle held intake (BOUNDED BY trickle: "
        "ingested / offered rows >= 0.99 and lag within one trigger) is experiment.limits.trickle_bound",
    ),
    MetricMeta(
        "corpus_drain_seconds",
        "s",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (BOUND_TRICKLE,),
        description="When intake_limit is trickle_rate: seconds the trickle needs to ingest the whole corpus at the rate it held (datagen rows / sustained_throughput_rps); a window this long drains it",
    ),
    MetricMeta(
        "bronze_busy_fraction",
        "ratio",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Share of the window bronze spent inside micro-batches (batches x median batch time / window, at most 1)",
    ),
    MetricMeta(
        "time_to_detect_seconds",
        "s",
        "lower",
        "performance",
        _CONT,
        _AML,
        (*_STREAM_CAPS, *_AML_CAPS),
        description="AML continuous. Median seconds from the newest bronze ingest of an alert's related transactions to the commit of the rule's alerts on the tick that first raised it (lower is better)",
    ),
    MetricMeta(
        "time_to_detect_p95_seconds",
        "s",
        "lower",
        "performance",
        _CONT,
        _AML,
        (*_STREAM_CAPS, *_AML_CAPS),
        description="AML continuous. 95th percentile of time_to_detect (histogram bin upper edge, 10 s bins)",
    ),
    MetricMeta(
        "time_to_detect_max_seconds",
        "s",
        "lower",
        "performance",
        _CONT,
        _AML,
        (*_STREAM_CAPS, *_AML_CAPS),
        description="AML continuous. Longest time to detect of any newly raised alert",
    ),
    MetricMeta(
        "time_to_detect_alerts",
        "count",
        "none",
        "diagnostic",
        _CONT,
        _AML,
        (),
        description="AML continuous. Newly raised alerts the time to detect is measured over",
    ),
    MetricMeta(
        "time_to_detect_late_alerts",
        "count",
        "none",
        "diagnostic",
        _CONT,
        _AML,
        (),
        description="AML continuous. Measured alerts whose related transactions were all in silver before the previous detection pass (re-raised after a rule error, or evidence outside related_txn_ids); included in the percentiles",
    ),
    MetricMeta(
        "time_to_detect_unmeasured_cycles",
        "count",
        "none",
        "diagnostic",
        _CONT,
        _AML,
        (),
        description="AML continuous. Gold cycles that logged no time-to-detect line; their alerts are measured on the next cycle, late by one cycle",
    ),
    MetricMeta(
        "corpus_drained",
        "bool",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="True when every datagen row reached bronze and silver committed all of them before the window ended: freshness covers only gold cycles that saw new data, and arrival_seconds stops at bronze's last write",
    ),
    MetricMeta(
        "total_rows_processed",
        "rows",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Rows taken in across all streaming stages inside the measurement window, summed: gold re-reads all of silver each cycle, so this counts silver rows many times and is not distinct rows. The distinct volume is bronze's and silver's window rows",
    ),
    MetricMeta(
        "total_s3_objects",
        "count",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Total S3 objects across bronze/silver/gold buckets at end of run. Growth rate vs retention capacity is the key signal -- if this grows unbounded, metadata ops degrade",
    ),
    MetricMeta(
        "query_time_event_age_seconds",
        "s",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        source="derived",
        description="Diagnostic, not freshness, and not in the scorecard (pipeline_benchmark.diagnostics). Median age of the newest event date in gold at benchmark query time (query time minus MAX(interaction_date), day resolution). It tracks where the corpus's event timestamps sit, not how stale gold is; data_freshness_seconds is the freshness score. Replaces query_time_freshness_seconds, which carried this figure under a freshness name",
    ),
    MetricMeta(
        "in_stream_composite_qph",
        "QpH",
        "higher",
        "performance",
        _CONT,
        _ALL_WL,
        _AML_CAPS,
        blended_by_rounds=True,
        description="Median QpH from in-stream benchmark rounds with a QpH (AML: the fixed full query set's rounds)",
    ),
    MetricMeta(
        "benchmark_rounds_count",
        "count",
        "none",
        "diagnostic",
        _CONT,
        _ALL_WL,
        (),
        description="Number of in-stream benchmark rounds executed",
    ),
    MetricMeta(
        "qph_degradation_pct",
        "pct",
        "lower",
        "performance",
        _CONT,
        _ALL_WL,
        (),
        blended_by_rounds=True,
        description="QpH degradation from first-half to second-half of sustained run (positive = slower, negative = faster)",
    ),
    MetricMeta(
        "qph_degradation_withheld",
        "text",
        "none",
        "label",
        _CONT,
        _ALL_WL,
        (),
        description="Continuous. Why qph_degradation_pct is not recorded though the run has four or more rounds: the rounds ran different query sets, so the two halves time different work",
    ),
    MetricMeta(
        "time_to_value_seconds",
        "s",
        "lower",
        "performance",
        _BATCH,
        _ALL_WL,
        _PIPELINE_CAPS,
        description="Wall-clock seconds from first input to queryable gold (lower is better)",
    ),
    MetricMeta(
        "scale_ratio",
        "ratio",
        "target",
        "correctness",
        _BATCH,
        _ALL_WL,
        (),
        description="Actual data volume / expected volume for the scale factor (1.0 = complete)",
    ),
    MetricMeta(
        "time_to_value_datagen_excluded_seconds",
        "s",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description=(
            "Multi-cycle Customer 360 batch: seconds of the cycles' datagen inside the "
            "time-to-value span, left out of time_to_value_seconds"
        ),
    ),
    MetricMeta(
        "cycle_progression",
        "struct",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="Per-cycle elapsed time, QpH, and table health for multi-cycle batch runs",
    ),
    MetricMeta(
        "maintenance_elapsed_seconds",
        "s",
        "lower",
        "performance",
        _BOTH,
        _ALL_WL,
        (BOUND_MAINTENANCE,),
        description="Total seconds spent on expire_snapshots + remove_orphan_files + compaction",
    ),
    MetricMeta(
        "maintenance_stopped",
        "bool",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="True when pre-benchmark maintenance stopped early (a statement timed out or the 30 min cap hit); a statement may still have been running, so post_compaction_qph is not a clean measurement and maintenance_value_pct is null",
    ),
    MetricMeta(
        "maintenance_stop_reason",
        "text",
        "none",
        "label",
        _BATCH,
        _ALL_WL,
        (),
        description="Why pre-benchmark maintenance stopped",
    ),
    MetricMeta(
        "maintenance_live_streams",
        "bool",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="True when stream apps were present (or could not be read) during pre-benchmark maintenance; the post-maintenance QpH was measured with writers live and is not gated",
    ),
    MetricMeta(
        "maintenance_live_streams_reason",
        "text",
        "none",
        "label",
        _BATCH,
        _ALL_WL,
        (),
        description="Which stream apps were present, and any read errors",
    ),
    MetricMeta(
        "maintenance_pct_of_pipeline",
        "pct",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Maintenance seconds as a percentage of pipeline plus maintenance time (batch: time_to_value_seconds + maintenance; continuous: the run's wall clock)",
    ),
    MetricMeta(
        "pre_compaction_file_count",
        "count",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Iceberg data files before rewrite_data_files / OPTIMIZE",
    ),
    MetricMeta(
        "post_compaction_file_count",
        "count",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Iceberg data files after rewrite_data_files / OPTIMIZE",
    ),
    MetricMeta(
        "compaction_ratio",
        "ratio",
        "higher",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="pre/post file count ratio (higher = more compaction benefit)",
    ),
    MetricMeta(
        "snapshots_expired",
        "count",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Number of snapshots removed by expire_snapshots",
    ),
    MetricMeta(
        "orphan_files_removed",
        "count",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="Number of orphan files cleaned up by remove_orphan_files",
    ),
    MetricMeta(
        "storage_reclaimed_mb",
        "MB",
        "none",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        description="MB of storage freed by maintenance operations",
    ),
    MetricMeta(
        "pre_compaction_qph",
        "QpH",
        "higher",
        "performance",
        _BATCH,
        _ALL_WL,
        _AML_CAPS,
        description="QpH measured before maintenance (on uncompacted data)",
    ),
    MetricMeta(
        "post_compaction_qph",
        "QpH",
        "higher",
        "performance",
        _BATCH,
        _ALL_WL,
        (BOUND_MAINTENANCE, *_AML_CAPS),
        description="QpH measured after maintenance (on compacted data) -- the primary QpH score",
    ),
    MetricMeta(
        "maintenance_value_pct",
        "pct",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="QpH change from maintenance over the queries that succeeded in both runs: (post - pre) / pre * 100; null when not measurable or within the within-round spread",
    ),
    MetricMeta(
        "maintenance_value_reason",
        "text",
        "none",
        "label",
        _BATCH,
        _ALL_WL,
        (),
        description="Why maintenance_value_pct is null: not measurable, one sample per query, or within noise",
    ),
    MetricMeta(
        "benchmark_samples_per_query",
        "count",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="Timed samples per query in the scored benchmark round (QpH uses the per-query median; 1 means no measured spread)",
    ),
    MetricMeta(
        "qph_spread",
        "struct",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="QpH of the slowest and fastest round the per-query samples allow, and their relative range",
    ),
    MetricMeta(
        "maintenance_paired_queries",
        "count",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="Queries that succeeded before and after maintenance (the base of maintenance_value_pct)",
    ),
    MetricMeta(
        "maintenance_settle_seconds",
        "s",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="Seconds from maintenance end until a storage-bound probe query was stable, before the post-maintenance round; not counted in time_to_value",
    ),
    MetricMeta(
        "maintenance_settled",
        "bool",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="True when the probe settled within the cap; false means the post round ran on unsettled storage and maintenance_value_pct is null",
    ),
    MetricMeta(
        "maintenance_settle_capped",
        "bool",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="True when the settle wait reached benchmark.maintenance_settle.max_seconds",
    ),
    MetricMeta(
        "maintenance_settle_verified",
        "bool",
        "none",
        "diagnostic",
        _BATCH,
        _ALL_WL,
        (),
        description="False when there was no pre-maintenance probe time (scale >= 50): the probes agreed with each other, which a slow plateau also does",
    ),
    MetricMeta(
        "loop_business_seconds_per_mrow",
        "s/M rows",
        "lower",
        "performance",
        _LOOP,
        _AML,
        (),
        source="derived",
        description="Loop runs: seconds the iteration's business Spark stages took per million rows of silver history at its tag, datagen and the measurement stages left out; the run's value is the last iteration's. A flat line means cost grows in proportion to history, a rising one means the platform is slowing per unit of work. loop_business_seconds is its absolute companion",
    ),
    MetricMeta(
        "loop_business_seconds",
        "s",
        "lower",
        "performance",
        _LOOP,
        _AML,
        (),
        source="derived",
        description="Loop runs: seconds the iteration's business Spark stages took, datagen and the measurement stages left out; the run's value is the last iteration's. The pipeline rebuilds silver each month, so this grows with history even when loop_business_seconds_per_mrow is flat",
    ),
    MetricMeta(
        "loop_investigator_p50_seconds",
        "s",
        "lower",
        "performance",
        _LOOP,
        _AML,
        (),
        source="derived",
        description="Loop runs: the largest per-query median over the investigator sessions of the iteration (IQ1 to IQ4), the query an analyst waits on longest; absolute, expected to move with data; the run's value is the last iteration's",
    ),
    MetricMeta(
        "loop_maintenance_seconds_per_gb",
        "s/GiB",
        "lower",
        "performance",
        _LOOP,
        _AML,
        (),
        source="derived",
        description="Loop runs: seconds the iteration's table maintenance took per GiB of silver current data; the run's value is the last iteration's",
    ),
    MetricMeta(
        "loop_metadata_bytes_per_gb",
        "bytes/GiB",
        "lower",
        "performance",
        _LOOP,
        _AML,
        (),
        source="derived",
        description="Loop runs: bytes under every table's metadata prefix (bronze, silver and gold) per GiB of silver current data, at the end of the iteration; the run's value is the last iteration's",
    ),
    MetricMeta(
        "storage_multiple_total",
        "ratio",
        "lower",
        "diagnostic",
        _BOTH,
        _ALL_WL,
        (),
        source="derived",
        description="Physical over logical table bytes at run end (storage_multiple.total.multiple): a condition of the maintenance policy, not a system score",
    ),
)

#: Renamed keys a stored record may carry, to the key they became.
ALIASES: dict[str, str] = {
    # Carried the event-age figure under a freshness name until 1.6.
    "query_time_freshness_seconds": "query_time_event_age_seconds",
}

#: Batch stage short names (``PipelineBenchmark`` stages) to the job type
#: whose caps bound them. Continuous stages use the same short names.
STAGE_JOB_TYPES: dict[str, str] = {
    "bronze": "bronze-verify",
    "silver": "silver-build",
    "gold": "gold-finalize",
    "datagen": "datagen",
    "query": "query",
}
_STAGE_CAPS = (
    "{job}: executor cap",
    "{job}: concurrent executor budget",
    BOUND_AUTOSIZE,
    BOUND_RULE_CAP,
    BOUND_TM_ALERTS,
)

#: Open-namespace keys: (pattern, entries). ``{job}`` in a cap is replaced
#: by the stage's job type.
PATTERNS: tuple[tuple[re.Pattern[str], tuple[MetricMeta, ...]], ...] = (
    (
        re.compile(r"^query_qph_.+$"),
        (
            # The batch per-query QpH comes from the post-maintenance round,
            # as composite_qph does.
            MetricMeta(
                "query_qph_<query>",
                "QpH",
                "higher",
                "performance",
                _BATCH,
                _ALL_WL,
                (BOUND_MAINTENANCE, *_AML_CAPS),
                description="One query's QpH (3600 / its median seconds)",
            ),
            MetricMeta(
                "query_qph_<query>",
                "QpH",
                "higher",
                "performance",
                _CONT,
                _ALL_WL,
                _AML_CAPS,
                description="One query's QpH (3600 / its median seconds)",
            ),
        ),
    ),
    (
        # Stages a continuous run also times for real: datagen and the
        # post-window query benchmark.
        re.compile(r"^(?P<stage>datagen|query)_seconds$"),
        (
            MetricMeta(
                "<stage>_seconds",
                "s",
                "lower",
                "performance",
                _BOTH,
                _ALL_WL,
                _STAGE_CAPS,
                description="One stage's elapsed seconds",
            ),
        ),
    ),
    (
        re.compile(r"^(?P<stage>bronze|silver|gold)_seconds$"),
        (
            MetricMeta(
                "<stage>_seconds",
                "s",
                "lower",
                "performance",
                _BATCH,
                _ALL_WL,
                _STAGE_CAPS,
                description="One batch stage's elapsed seconds",
            ),
            MetricMeta(
                "<stage>_seconds",
                "s",
                "none",
                "config_bound",
                _CONT,
                _ALL_WL,
                description=(
                    "One continuous stream stage's seconds: the stream ran for the whole "
                    "window, so this is the window length, not a measurement"
                ),
            ),
        ),
    ),
)


def _by_id(entries: Iterable[MetricMeta]) -> dict[str, tuple[MetricMeta, ...]]:
    out: dict[str, tuple[MetricMeta, ...]] = {}
    for m in entries:
        out[m.id] = (*out.get(m.id, ()), m)
    return out


_BY_ID = _by_id(_ENTRIES)


def _merged(entries: tuple[MetricMeta, ...]) -> MetricMeta:
    """The first (batch) entry of a mode-split key with every entry's modes,
    caps and ``blended_by_rounds``: ``lookup(key, None)`` when the entries agree on unit,
    direction and band, and ``capped_by`` without a mode always."""
    first = entries[0]
    if len(entries) == 1:
        return first
    caps: list[str] = []
    for m in entries:
        caps += [c for c in m.cap_dependence if c not in caps]
    modes = frozenset().union(*(m.modes for m in entries))
    return replace(
        first,
        modes=modes,
        cap_dependence=tuple(caps),
        blended_by_rounds=any(m.blended_by_rounds for m in entries),
    )


#: Every exact key and its entries, one per mode set (most keys have one).
METRICS: dict[str, tuple[MetricMeta, ...]] = dict(_BY_ID)


def canonical_mode(mode: str | None) -> str | None:
    """``batch``, ``sustained`` (also spelled ``continuous``), ``loop`` or
    None. Raises ValueError on anything else, so a typo cannot pick the batch
    entry silently."""
    if mode is None or mode in (BATCH, LOOP):
        return mode
    if mode in ("continuous", CONTINUOUS):
        return CONTINUOUS
    raise ValueError(f"unknown pipeline mode {mode!r}")


class ModeRequired(ValueError):
    """``lookup(key, None)`` on a key whose meaning depends on the mode."""


def _pick(entries: tuple[MetricMeta, ...], mode: str | None, key: str) -> MetricMeta:
    if mode is None:
        if len({(m.unit, m.direction, m.band) for m in entries}) > 1:
            raise ModeRequired(f"metric {key} differs by mode; pass the run's mode")
        # Same meaning in every mode (only the caps differ): every mode's caps.
        return _merged(entries)
    for m in entries:
        if mode in m.modes:
            return m
    # Registered for the other mode only: the key is not emitted in this
    # one. Its single entry, rather than None, keeps a stored record's stray
    # key readable.
    if len(entries) == 1:
        return entries[0]
    raise ModeRequired(f"metric {key} has no {mode} entry")


def lookup(key: str, mode: str | None) -> MetricMeta | None:
    """The metadata of score *key* in *mode* (``batch``, ``sustained`` or
    ``continuous``), or None for a key the registry does not know (a reader
    then treats it as not directional). *mode* has no default; None is
    accepted only for a key whose meaning does not depend on the mode, and
    raises ``ModeRequired`` otherwise, so no reader gets one mode's answer
    for the other's record."""
    mode = canonical_mode(mode)
    key = ALIASES.get(key, key)
    entries = _BY_ID.get(key)
    if entries:
        return _pick(entries, mode, key)
    for pattern, metas in PATTERNS:
        m = pattern.match(key)
        if not m:
            continue
        meta = replace(_pick(metas, mode, key), id=key)
        stage = m.groupdict().get("stage")
        if stage:
            job = STAGE_JOB_TYPES[stage]
            meta = replace(
                meta, cap_dependence=tuple(c.format(job=job) for c in meta.cap_dependence)
            )
        return meta
    return None


def _lookup_or_none(key: str, mode: str | None) -> MetricMeta | None:
    """``lookup``, with a mode-split key under an unknown mode read as
    unknown (no better side), for readers that only colour or label."""
    try:
        return lookup(key, mode)
    except ModeRequired:
        return None


def is_directional(key: str, mode: str | None) -> bool:
    """Whether a delta in *key* has a better side; False for an unknown key
    and for a mode-split key when the mode is unknown."""
    meta = _lookup_or_none(key, mode)
    return bool(meta and meta.directional)


def higher_is_better(key: str, mode: str | None) -> bool:
    meta = _lookup_or_none(key, mode)
    return bool(meta and meta.directional and meta.direction == "higher")


def direction_hint(key: str, mode: str | None) -> str:
    """``higher is better``, ``lower is better``, or "" for a metric with
    no better side."""
    meta = _lookup_or_none(key, mode)
    if meta is None or not meta.directional:
        return ""
    return f"{meta.direction} is better"


def capped_by(
    key: str, bound_kinds: Iterable[str], mode: str | None, *, extra: Iterable[str] = ()
) -> list[str]:
    """The kinds in *bound_kinds* (``limits.bound_kinds``) and *extra* that
    cap *key*'s value; with *mode* None, against every mode's caps. *extra*
    carries a bound the record states elsewhere: ``BOUND_TRICKLE`` when the
    trickle held intake."""
    meta = _mode_free(key) if mode is None else lookup(key, mode)
    if meta is None:
        return []
    return [
        b
        for b in (*bound_kinds, *extra)
        if any(fnmatch.fnmatchcase(b, c) for c in meta.cap_dependence)
    ]


def descriptions() -> dict[str, str]:
    """Score key -> description, as metrics.json ``score_descriptions``."""
    return {k: v[0].description for k, v in METRICS.items() if v[0].source == "scores"}


def _mode_free(key: str) -> MetricMeta | None:
    """The batch entry with every mode's caps (``_merged``), for a reader
    of stored numbers without a mode."""
    key = ALIASES.get(key, key)
    if key in _BY_ID:
        return _merged(_BY_ID[key])
    for pattern, metas in PATTERNS:
        if pattern.match(key):
            return replace(_merged(metas), id=key)
    return None


def _check(entries: Iterable[MetricMeta]) -> None:
    for m in entries:
        if m.unit not in UNITS:
            raise ValueError(f"metric {m.id}: unknown unit {m.unit!r}")
        if (m.band == "guard") != (m.guard_range is not None):
            raise ValueError(f"metric {m.id}: a guard band needs a guard_range, and only it")


_check(_ENTRIES)
_check(m for _p, metas in PATTERNS for m in metas)
