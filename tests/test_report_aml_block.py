"""The AML results block, the cap label on the AML totals, and the rule
labels in the scorecard and the limits panel.

Expected values are read from the record by the test. The per-reason-code
and covered-recall tables are tested on fixture records edited to carry the
per-code and covered-recall fields (``recall_by_code`` /
``fp_by_code``: ``{rule: {code: fraction}}``; ``mode: "covered"`` with
``covered.typologies[]``), since no stored record holds them yet.
"""

from __future__ import annotations

import re
from datetime import datetime
from html import unescape

import pytest

from lakebench.metrics import PipelineMetrics
from lakebench.metrics.collector import StreamingJobMetrics
from tests.fixtures.report_consistency_helpers import _render_dict, mismatches
from tests.fixtures.report_goldens import page_text, render
from tests.fixtures.stored_records import load_record


def _plain(html: str) -> str:
    html = re.sub(r"<style>.*?</style>", " ", page_text(html), flags=re.S)
    return re.sub(r"\s+", " ", unescape(re.sub(r"<[^>]+>", " ", html)))


def _funnel(text: str) -> str:
    i = text.index("AML results funnel")
    return text[i : text.index("Transaction Monitoring Operations", i)]


def test_aml_block_values():
    """1320bd: funnel counts, their sources and the per-rule recall and
    chance equal the record."""
    record = load_record("1320bd")
    ops = record["tm_operations"]["ops"]
    scoring = record["financial_scoring"]
    text = _plain(render("1320bd"))
    funnel = _funnel(text)
    assert (
        f"Rule alerts (scoring) {scoring['total_alerts']:,} financial_scoring.total_alerts"
        in funnel
    )
    assert (
        f"Rule alerts in gold.alerts (TM) {ops['alerts_total']:,} tm_operations.ops.alerts_total"
        in funnel
    )
    assert f"dispositioned on customers (monitored) {ops['funnel']['alerts']:,}" in funnel
    for k, v in ops["alerts_by_disposition"].items():
        assert f"disposition: {k} {v:,} tm_operations.ops.alerts_by_disposition.{k}" in funnel
    assert f"SARs filed {ops['sars_filed']:,} tm_operations.ops.sars_filed" in funnel
    per = ops["funnel"]["alerts"] / ops["reconciliation"]["completeness.customers"]
    assert f"customer alerts per customer {per:.2f}" in funnel
    # Reconciliation labels.
    assert "scoring and TM rule alerts agree" in funnel
    assert (
        "TM rule alerts = customer + non-customer dispositions - withdrawn carried alerts" in funnel
    )
    assert "dispositions sum to customer + non-customer dispositions" in funnel
    cont = ops["reconciliation"]["funnel.continuing_sars"]
    assert f"SARs filed = {ops['funnel']['sars']:,} on alert cases + {cont:,}" in funnel
    # Per-rule recall with chance beside it.
    recall = next(t for t in scoring["typologies"] if t["typology_type"] == "rapid_layering")
    chance = scoring["chance_by_rule"]["W4_risk_propagation"]
    assert (
        f"W4_risk_propagation rapid_layering 98,479 {recall['recall'] * 100:.1f}% "
        f"{chance * 100:.1f}%" in text
    )


def test_funnel_names_a_difference_it_cannot_explain():
    record = load_record("1320bd")
    record["financial_scoring"]["total_alerts"] += 10
    text = _plain(_render_dict(record))
    assert "scoring rule alerts differ from TM's by +10; the record does not say why" in text


def test_off_target_shows_the_alerts_behind_the_percentage():
    record = load_record("1320bd")
    fs = record["financial_scoring"]
    fs["nonplanted_alerts_by_rule"] = {"W5_sanctions_match": 123}
    html = _render_dict(record)
    text = _plain(html)
    assert f"{fs['fp_rate_by_rule']['W5_sanctions_match'] * 100:.1f}% (123)" in text
    assert f"Off-target alerts: {fs['fp_alerts']:,} | Overall off-target rate" in text
    assert mismatches(record, html) == []
    # A record from before the per-rule count was stored shows the percentage alone.
    del fs["nonplanted_alerts_by_rule"]
    assert "% (123)" not in _plain(_render_dict(record))


def test_reason_code_table():
    record = load_record("1320bd")
    record["financial_scoring"]["recall_by_code"] = {
        "W2_structuring": {"W2.base": 0.099, "W2.split": 0.05}
    }
    record["financial_scoring"]["fp_by_code"] = {"W2_structuring": {"W2.base": 0.993}}
    html = _render_dict(record)
    text = _plain(html)
    assert "By reason code" in text
    assert "W2_structuring W2.base 9.9% 99.3%" in text
    assert "W2_structuring W2.split 5.0% -" in text
    assert mismatches(record, html) == []


def _covered(status: str = "scored") -> dict:
    record = load_record("ebb26f")
    record["financial_scoring"] = {
        "mode": "covered",
        "status": status,
        "reason": "snapshot silver.transactions expired before scoring"
        if status == "not_scored"
        else None,
        "covered": {
            "typologies": [
                {
                    "typology_type": "rapid_layering",
                    "recall_covered": 0.612,
                    "covered_instances": 300,
                    "corpus_instances": 889,
                    "coverage": 0.3375,
                    "no_participant_txns": 0,
                }
            ],
            "excluded_typologies": {},
        },
        "chance_by_rule": {"W4_risk_propagation": 0.05},
    }
    return record


def test_continuous_recall_covered_with_coverage():
    record = _covered()
    html = _render_dict(record)
    text = _plain(html)
    assert "Recall over covered instances (uncalibrated, in-sample)" in text
    assert "rapid_layering 201,503 61.2% covered, coverage 33.8% 5.0%" in text
    assert "Chance (covered)" in text and "Off-target (covered)" in text
    assert "Recall (uncalibrated, in-sample)" not in text
    assert mismatches(record, html) == []


@pytest.mark.parametrize(
    ("rule", "cap", "full"),
    [
        # W1 on vertex-cap is a Lakebench cap the verdict lists in rule_caps:
        # the funnel, Total alerts and off-target rate all carry it.
        ("W1_connected_components", "vertex-cap", True),
        # A cap skip is labelled whether or not the verdict's allowed set lists
        # it (metrics/bounds.py's rule).
        ("W2_structuring", "edge-cap", False),
    ],
)
def test_a_rule_skipped_on_a_cap_labels_the_totals(rule, cap, full):
    record = load_record("1320bd")
    gold = next(j for j in record["jobs"] if j["job_type"] == "gold-finalize")
    gold["rules_skipped"][rule] = cap
    if not full:
        gold["alerts_by_rule"].pop(rule, None)
    text = _plain(_render_dict(record))
    assert f"BOUNDED BY: rule {rule} cap" in text, rule
    if full:
        total = record["financial_scoring"]["total_alerts"]
        assert (
            f"Total alerts over the rules that ran ({rule} skipped: {cap}): "
            f"{total:,} BOUNDED BY: rule {rule} cap" in text
        )
        assert re.search(r"Overall off-target rate .*?: \d+\.\d% BOUNDED BY: rule W1", text)
        funnel = _funnel(text)
        assert f"Rule alerts (scoring) {total:,} BOUNDED BY: rule {rule} cap" in funnel
        assert "Every count here comes from the rules that ran" in funnel


def test_totals_not_capped_on_a_data_skip():
    """giant-component is not a Lakebench cap: the totals say they cover
    the rules that ran, with no BOUNDED BY."""
    text = _plain(render("1320bd"))
    i = text.index("Total alerts")
    line = text[i : text.index("Subject customer check", i)]
    assert "over the rules that ran (W1_connected_components skipped: giant-component)" in line
    assert "BOUNDED BY" not in line


def test_nested_counts_and_withdrawn_alerts_reconcile():
    """tm_operations: undeclared non-customers are inside the non-customer
    count, over-capacity alerts inside the customer count, and withdrawn
    carried alerts are dispositioned but not in gold.alerts. A record with
    all three non-zero still reconciles."""
    record = load_record("1320bd")
    ops = record["tm_operations"]["ops"]
    ops["alerts_noncustomer_undeclared"] = 5
    ops["alerts_over_capacity"] = 50
    ops["alerts_withdrawn_carried"] = 100
    ops["funnel"]["alerts"] += 100
    ops["alerts_by_disposition"]["closed_nfa"] += 100
    text = _plain(_render_dict(record))
    funnel = _funnel(text)
    assert "of which not declared as counterparties 5" in funnel
    assert "of which over the per-customer cap (held back, not worked) 50 " in funnel
    assert "of which withdrawn, carried from an earlier cycle 100" in funnel
    # The cap bounds what was worked after it.
    sars = ops["sars_filed"]
    assert f"SARs filed {sars:,} BOUNDED BY: tm_max_alerts_per_customer" in funnel
    assert "TM rule alerts = customer + non-customer dispositions - withdrawn" in funnel
    assert "dispositions sum to customer + non-customer dispositions" in funnel
    assert "differ" not in funnel


def test_continuous_totals_name_their_scope():
    record = _covered()
    record["financial_scoring"].update(total_alerts=39075, fp_rate=0.9)
    text = _plain(_render_dict(record))
    assert "Total alerts over the rules continuous mode runs: 39,075" in text
    assert "Overall off-target rate (covered)" in text


# The AML continuous scorecard shows the per-rule counts gold-refresh
# measured, and per-rule recall whenever the run carries scoring data.


def _metrics(run_id="20260925-000000-abcdef", **kw):
    return PipelineMetrics(
        run_id=run_id,
        deployment_name="p14",
        start_time=datetime(2026, 9, 25, 0, 0, 0),
        end_time=datetime(2026, 9, 25, 0, 30, 0),
        **kw,
    )


def _aml_continuous(scoring=None):
    gold = StreamingJobMetrics(
        job_name="lakebench-gold-refresh",
        job_type="gold-refresh",
        ttd_by_rule={
            "W2_structuring": {"alerts": 17993, "p50_seconds": 200.0},
            "W17_layering_chain": {"alerts": 215296, "p50_seconds": 470.0},
        },
        success=True,
    )
    return _metrics(
        success=True,
        streaming=[gold],
        config_snapshot={"workload": {"schema": "financial"}, "pipeline_mode": "sustained"},
        financial_scoring=scoring,
    )


def _scorecard_text(m):
    from lakebench.reports.scorecard import get_scorecard_block

    html = get_scorecard_block("financial").render_detail_html(m)
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))


def test_aml_continuous_renders_per_rule_recall_from_scoring():
    scoring = {
        "total_alerts": 233289,
        "fp_rate": 0.5,
        "typologies": [
            {
                "typology_type": "micro_structuring",
                "recall": 0.98,
                "incidental_recall": 0.99,
                "detection_status": "scored",
            },
            {
                "typology_type": "stack",
                "recall": 0.75,
                "incidental_recall": 0.8,
                "detection_status": "scored",
            },
        ],
    }
    text = _scorecard_text(_aml_continuous(scoring))
    assert "W2_structuring micro_structuring 17,993 98.0%" in text
    assert "W17_layering_chain stack 215,296 75.0%" in text
    assert "Recall is not scored" not in text


# ---------------------------------------------------------------------------
# Rule labels in the scorecard and the limits panel
# ---------------------------------------------------------------------------


def _text(run_id: str) -> str:
    return _plain(render(run_id))


def _section(text: str, start: str, end: str) -> str:
    i = text.index(start)
    return text[i : text.index(end, i + len(start))]


def test_continuous_excluded_rules_are_not_no_data_and_counted():
    """A record keeps the rules its run excluded: ebb26f ran before W5 and
    W6 joined continuous, so they read excluded, never no data, and the limits
    panel counts the excluded rules that did not run."""
    from lakebench.metrics.storage import MetricsStorage
    from lakebench.metrics.verdict import continuous_excluded_rules

    record = load_record("ebb26f")
    excluded = continuous_excluded_rules(
        MetricsStorage.__new__(MetricsStorage)._dict_to_metrics(record)
    )
    assert {"W5_sanctions_match", "W6_pep_counterparty"} <= excluded
    text = _text("ebb26f")
    table = _section(text, "Detection Scorecard", "Continuous run: counts")
    for rule in excluded:
        row = re.search(rf"{rule} \S+ (.*?)(?= W\d|$)", table)
        assert row and "excluded in continuous mode" in row.group(1), rule
    assert "no data" not in table
    executed = set(record["experiment"]["rules"]["executed"])
    not_run = [r for r in excluded if r not in executed]
    panel = _section(text, "Limits", "Generated by Lakebench")
    assert f"{len(not_run)} detection rules not run in continuous mode" in panel


def test_aml_recall_labelled_and_skips_counted():
    record = load_record("1320bd")
    skipped = record["experiment"]["rules"]["skipped"]
    check = record["financial_scoring"]["subject_customer_check"]
    text = _text("1320bd")
    panel = _section(text, "Limits", "Generated by Lakebench")
    names = ", ".join(f"{k} ({v})" for k, v in sorted(skipped.items()))
    assert f"{len(skipped)} detection rule(s) skipped: {names}" in panel
    assert "AML recall is uncalibrated and in-sample" in panel
    assert "Recall (uncalibrated, in-sample)" in text
    assert (
        f"Subject customer check: {check['status']} ({check['subjects']:,} planted subjects" in text
    )


def test_rescreen_only_instances_left_out_are_counted_on_the_page():
    """Covered recall leaves out the sanctions instances only a rescreen
    finds (continuous W5 screens on arrival); the page says how many."""
    from lakebench.benchmark.aml_queries import RULE_TARGETS

    record = load_record("ebb26f")
    typ = RULE_TARGETS["W5_sanctions_match"]
    record["financial_scoring"] = {
        "mode": "covered",
        "status": "scored",
        "covered": {
            "rules": [{"rule_id": "W5_sanctions_match", "status": "ran", "reason": None}],
            "typologies": [
                {
                    "typology_type": typ,
                    "recall_covered": 0.5,
                    "covered_instances": 10,
                    "corpus_instances": 20,
                    "coverage": 0.5,
                    "rescreen_only_excluded": 3,
                    "detection_status": "scored",
                    "designated_rules": "W5_sanctions_match",
                }
            ],
        },
    }
    text = _plain(_render_dict(record))
    assert "3 rescreen-only instances left out" in text


# ---------------------------------------------------------------------------
# The Loop section
# ---------------------------------------------------------------------------


def _loop_record(iterations: int = 3) -> dict:
    """The 1320bd batch record turned into a loop run of *iterations*, each
    iteration's record built by the real builders."""
    import types

    from lakebench.metrics import loop_record as LR

    def job(job_type, seconds, cpu):
        return types.SimpleNamespace(
            job_type=job_type,
            success=True,
            elapsed_seconds=seconds,
            error_message=None,
            cpu_seconds_requested=cpu,
            executor_count=2,
            input_size_gb=0.0,
            output_size_gb=0.0,
        )

    record = load_record("1320bd")
    gold = next(j for j in record["jobs"] if j["job_type"] == "gold-finalize")
    record["pipeline_benchmark"]["pipeline_mode"] = "loop"
    record["cycles"] = []
    summary_inputs = []
    for k in range(1, iterations + 1):
        periods = [
            {
                "k": i,
                "min_ts": "2021-01-03T00:00:00",
                "max_ts": f"{2022 + (14 + i) // 12}-{(14 + i) % 12 + 1:02d}-10T00:00:00",
            }
            for i in range(1, k + 1)
        ]
        rec = LR.build_iteration(
            k,
            [
                job("bronze-verify", 10.0 * k, 100.0),
                job("silver-build", 40.0 * k, 800.0),
                job("gold-finalize", 90.0, 2000.0),
                job("loop-tag", 7.0, 50.0),
            ],
            [
                {
                    "event": "tag",
                    "k": k,
                    "table": "silver.transactions",
                    "total_records": 2_000_000 * k,
                }
            ],
            {
                "periods": periods,
                "investigators": {
                    "sessions_requested": 8,
                    "sessions_run": 8,
                    "status": "pass",
                    "latency": {"IQ1": {"p50_s": 1.5 * k, "p95_s": 3.0, "n": 8, "failed": 0}},
                },
                "maintenance": {"maintenance_s": 20.0 * k},
                "storage": {
                    "tables": [
                        {"table": "silver.transactions", "layer": "silver", "metadata_bytes": 1e6}
                    ],
                    "layers": {"silver": {"physical_bytes": 2**31, "current_bytes": 2**31}},
                },
            },
        )
        summary_inputs.append(rec)
        record["cycles"].append(
            {
                "cycle_index": k - 1,
                "jobs": [
                    {
                        **gold,
                        "alerts_by_rule": {
                            "W2_structuring": 10 * k,
                            "W5_sanctions_match": k,
                            **({"ML1_model": 7 * k} if k > 1 else {}),
                        },
                    }
                ],
                "loop": rec,
            }
        )
    record["loop"] = {
        "status": "pass",
        "failed_iteration": None,
        "summary": LR.loop_summary(summary_inputs),
    }
    return record


def test_loop_section_shows_the_table_the_four_curves_and_alert_volume():
    text = _plain(_render_dict(_loop_record()))
    assert "Loop iterations" in text
    # The table is the terminal one: same columns, same values.
    for column in ("iter", "month", "rows M", "s/Mrow", "biz s", "inv p50", "maint s/GB", "alerts"):
        assert column in text
    assert "the month the newest data falls in" in text
    assert "not built yet" not in text
    assert "ML is the number of model alerts raised that iteration" in text
    assert "model is the decision: v<k> for a promotion, = for a kept model" in text
    assert "2023-05" in text
    # One block per curve, each named with its unit.
    for caption in (
        "Business seconds per million history rows, by stage",
        "Business seconds per iteration",
        "Investigator p50 (seconds)",
        "Maintenance seconds per GB of silver",
        "Metadata bytes per GB of silver",
    ):
        assert caption in text
    for stage in ("bronze-verify", "silver-build", "gold-finalize", "tag"):
        assert stage in text
    # Alert volume by rule; a rule with no model alerts shows a dash, never 0.
    volume = text[text.index("Alerts per iteration by rule") :]
    assert "W2_structuring 10 20 30" in volume
    assert "W5_sanctions_match 1 2 3" in volume
    assert "ML1_model - 14 21" in volume
    assert "ML -" not in volume


def test_a_batch_report_has_no_loop_section():
    text = _plain(_render_dict(load_record("1320bd")))
    for absent in ("Loop iterations", "Alerts per iteration by rule", "Investigator p50 (seconds)"):
        assert absent not in text


def test_a_loop_report_names_the_mode_and_does_not_judge_it_as_batch():
    record = _loop_record()
    record["experiment"]["effective_maintenance"]["reasons"] = [
        "compaction: never reached (the run ended before maintenance)"
    ]
    html = _render_dict(record)
    text = _plain(html)
    assert "Loop pipeline |" in text
    assert "Batch pipeline" not in text
    # A loop run's record judges only the slices it loaded, so the page has
    # no corpus-marker problem to show for the rest of the corpus.
    assert "no corpus marker" not in text
    assert "never reached" not in text
    assert "batch pre-benchmark" not in text
    assert "maintenance runs at the close of each iteration" in text


def test_loop_stage_colours_are_distinct_and_all_in_the_legend():
    from lakebench.reports.generator import ReportGenerator

    keys = ReportGenerator._LOOP_STAGE_COLORS
    colours = {stage: ReportGenerator._STAGE_COLORS[key] for stage, key in keys.items()}
    stages = ("bronze-verify", "silver-build", "ml-detect", "gold-finalize", "tag", "train")
    assert set(colours) == set(stages)
    assert len(set(colours.values())) == len(stages)
    html = _render_dict(_loop_record())
    legend = html[html.index("Business seconds per million history rows, by stage") :]
    for stage, colour in colours.items():
        assert f'background: {colour};"></span>{stage}</span>' in legend
