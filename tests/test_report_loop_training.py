"""The loop Training tab: every figure is a recorded or derived field.

The block is built from a trimmed copy of a real twelve-iteration run (three
iterations kept) and from synthetic edits of it, and each series is checked
against the record by hand.
"""

from __future__ import annotations

import copy
import re
import tempfile
from typing import Any

import pytest

from lakebench.metrics.storage import MetricsStorage
from lakebench.reports.loop_training import (
    PROMOTION_MARGIN,
    build_loop_training,
    render_loop_training,
)
from tests.fixtures.report_goldens import render_metrics
from tests.test_report_loop_replay import _record
from tests.test_report_replay import _record as _other_record
from tests.test_report_replay import _sustained_record


def _block(record: dict[str, Any] | None = None) -> dict[str, Any]:
    block = build_loop_training(record if record is not None else _record())
    assert block is not None
    return block


def _report(record: dict[str, Any]) -> str:
    with tempfile.TemporaryDirectory() as tmp:
        metrics = MetricsStorage(tmp)._dict_to_metrics(record)
    return render_metrics(metrics)


def _loops(record: dict[str, Any]) -> list[dict[str, Any]]:
    return [c["loop"] for c in record["cycles"]]


def _with_months(counts: list[int], seconds: list[float]) -> dict[str, Any]:
    """The fixture with every iteration a trained one: months and seconds set."""
    rec = _record()
    template = copy.deepcopy(rec["cycles"][-1])
    rec["cycles"] = []
    for n, (m, s) in enumerate(zip(counts, seconds, strict=True), start=1):
        cycle = copy.deepcopy(template)
        loop = cycle["loop"]
        loop["k"] = n
        loop["stages"]["train"]["seconds"] = s
        loop["business"]["model"]["train_months"] = [f"2025-{j:02d}" for j in range(1, m + 1)]
        loop["business"]["model"]["trained"] = True
        rec["cycles"].append(cycle)
    return rec


def test_tab_is_present_only_for_a_loop_record() -> None:
    html = _report(_record())
    assert ">Training</button>" in html
    assert 'id="lb-view-training"' in html
    assert "lb-view-training" in html.split("<script>(function(){var v=")[1]
    for other in (_other_record("batch"), _sustained_record()):
        page = _report(other)
        assert 'data-view="training"' not in page
        assert "lb-view-training" not in page
        assert "lb-training" not in page


def test_not_a_loop_record_builds_nothing() -> None:
    assert build_loop_training(_other_record("batch")) is None
    rec = _record()
    rec["cycles"] = []
    assert build_loop_training(rec) is None


def test_each_series_equals_the_record() -> None:
    rec = _record()
    block = _block(rec)
    loops = _loops(rec)
    assert len(block["iterations"]) == len(loops)
    for it, loop in zip(block["iterations"], loops, strict=True):
        stages = loop["stages"]
        biz = loop.get("business") or {}
        model = biz.get("model") or {}
        assert it["k"]["value"] == loop["k"]
        assert it["train_seconds"]["value"] == stages.get("train", {}).get("seconds")
        assert it["ml_detect_seconds"]["value"] == stages.get("ml-detect", {}).get("seconds")
        assert it["ml1_alerts"]["value"] == (biz.get("alerts") or {}).get("ML1_model")
        assert it["ml_only_escalations"]["value"] == biz.get("ml_only_escalations")
        for key in (
            "ap_challenger",
            "ap_production",
            "promoted",
            "reason",
            "eval_positives",
            "version_in_production",
            "units",
            "positives",
            "censored_units",
            "sample_fraction",
            "train_rows",
        ):
            assert it[key]["value"] == model.get(key), key
        assert it["capped"] is False


def test_throughput_is_rows_and_units_over_train_seconds() -> None:
    rec = _record()
    for it, loop in zip(_block(rec)["iterations"], _loops(rec), strict=True):
        model = (loop.get("business") or {}).get("model")
        seconds = loop["stages"].get("train", {}).get("seconds")
        if not model or not seconds:
            assert it["rows_per_second"]["value"] is None
            assert it["rows_per_second"]["basis"].startswith("NR")
            continue
        assert it["rows_per_second"]["value"] == pytest.approx(
            model["train_rows"] / seconds, abs=5e-4
        )
        assert it["units_per_second"]["value"] == pytest.approx(model["units"] / seconds, abs=5e-4)
        assert it["rows_per_second"]["basis"].startswith("derived")


def test_every_cell_has_a_path_and_a_basis() -> None:
    for it in _block()["iterations"]:
        for key, cell in it.items():
            if isinstance(cell, dict):
                assert cell["path"] and cell["basis"], key
                assert cell["basis"] == "recorded" or cell["basis"].startswith(("derived", "NR"))


def test_train_months_is_nr_on_a_record_made_before_the_field() -> None:
    block = _block()
    for it in block["iterations"]:
        assert it["train_months"]["value"] is None
        assert it["train_months"]["basis"].startswith("NR")
    assert block["fit"]["fitted"] is False


def test_train_months_counts_the_recorded_list() -> None:
    block = _block(_with_months([3, 4], [100.0, 200.0]))
    assert [it["train_months"]["value"] for it in block["iterations"]] == [3, 4]
    assert block["iterations"][0]["train_months"]["basis"].startswith("derived")


@pytest.mark.parametrize("counts", [[5, 5, 5, 5], [4, 5, 4, 5], [6]])
def test_fit_is_not_fitted_below_three_distinct_month_counts(counts: list[int]) -> None:
    block = _block(_with_months(counts, [100.0 + 10 * i for i in range(len(counts))]))
    assert block["fit"]["fitted"] is False
    assert block["fit"]["reason"].startswith("not fitted")
    assert "a" not in block["fit"] and "b" not in block["fit"]
    assert "not fitted" in render_loop_training(block)


def test_fit_recovers_a_known_line() -> None:
    counts = [2, 3, 5, 8, 12, 12]
    block = _block(_with_months(counts, [40.0 + 25.0 * m for m in counts]))
    fit = block["fit"]
    assert fit["fitted"] is True
    assert fit["a"] == pytest.approx(40.0, abs=1e-3)
    assert fit["b"] == pytest.approx(25.0, abs=1e-3)
    assert fit["basis"].startswith("derived")
    assert block["iterations"][2]["fitted_seconds"]["value"] == pytest.approx(165.0, abs=1e-2)
    html = render_loop_training(block)
    assert "a = 40.0 s fixed" in html and "b = 25.0 s per training month" in html


def test_fit_skips_iterations_that_did_not_train() -> None:
    rec = _with_months([2, 3, 5, 8], [90.0, 115.0, 165.0, 240.0])
    rec["cycles"][3]["loop"]["business"]["model"]["trained"] = False
    fit = _block(rec)["fit"]
    assert fit["points"] == 3 and fit["fitted"] is True
    assert fit["b"] == pytest.approx(25.0, abs=1e-3)


def test_sample_fraction_below_one_is_flagged() -> None:
    rec = _record()
    rec["cycles"][-1]["loop"]["business"]["model"]["sample_fraction"] = 0.4
    block = _block(rec)
    assert [it["capped"] for it in block["iterations"]] == [False, False, True]
    html = render_loop_training(block)
    assert html.count("(cap bound)") == 1
    assert "0.400 (cap bound)" in html
    assert "(cap bound)" not in render_loop_training(_block())


def test_margin_band_and_promotion_marker() -> None:
    block = _block()
    assert block["margin"]["value"] == PROMOTION_MARGIN == 0.01
    html = render_loop_training(block)
    # One promotion in the fixture (k=2, first model), one band per iteration
    # that has a production AP (k=6 only).
    assert html.count("promoted at k 2: ") == 1
    assert html.count("production AP to production AP + 0.01") == 1
    assert "Decisions are simulated" in html
    assert "benchmarks/aml/loop.md#train-and-promote" in html


def test_eval_positives_shown_as_n() -> None:
    html = render_loop_training(_block())
    assert "n (eval positives)" in html
    assert "18,247" in html and "18,023" in html


def test_scores_with_the_previous_iterations_model() -> None:
    block = _block(_with_months([3, 4], [100.0, 120.0]))
    html = render_loop_training(block)
    assert "ml-detect scores with" in html
    assert "ml-detect at k scores with the model from k-1" in html


def test_missing_values_render_as_nr_not_zero() -> None:
    block = _block()
    first = block["iterations"][0]
    for key in ("train_seconds", "ap_challenger", "ml1_alerts", "ml_detect_seconds", "units"):
        assert first[key]["value"] is None and first[key]["basis"].startswith("NR"), key
    assert first["rows_per_second"]["value"] is None
    assert ">NR</td>" in render_loop_training(block)


def test_render_is_byte_identical_run_to_run() -> None:
    assert render_loop_training(_block()) == render_loop_training(_block())
    assert _report(_record()) == _report(_record())


def test_render_has_no_script_and_every_figure_has_a_title() -> None:
    html = render_loop_training(_block())
    assert "<script" not in html
    assert "Date.now" not in html and "Math.random" not in html
    assert not re.findall(r'<td(?! title=| class="flag" title=)[^>]', html)
    assert 'title="cycles[2].loop.stages.train.seconds (recorded)"' in html
    assert 'title="cycles[2].loop.business.model.train_rows / ' in html


def test_script_escape_safety() -> None:
    rec = _record()
    rec["cycles"][-1]["loop"]["business"]["model"]["reason"] = '</script><b x="1">&'
    rec["cycles"][-1]["loop"]["business"]["model"]["promoted"] = True
    html = render_loop_training(_block(rec))
    assert "</script><b" not in html
    assert '<b x="1">' not in html
    assert "&lt;/script&gt;" in html


def test_page_styles_use_the_replay_sheet_under_the_training_id() -> None:
    html = render_loop_training(_block())
    assert "#lb-training .headline" in html and "#lb-training.loop .strip" in html
    assert "#lb-replay" not in html
    assert 'id="lb-replay"' not in html
