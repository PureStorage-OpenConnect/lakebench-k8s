"""The loop Workload replay page: markup, determinism and the report wiring.

The data block is checked in ``test_report_loop_replay.py``; these tests draw
it and read the page back.
"""

from __future__ import annotations

import json
import re
import tempfile
from typing import Any

import pytest

from lakebench.metrics.storage import MetricsStorage
from lakebench.reports.loop_replay import _CARDS, _LOOP_JS, build_loop_replay, render_loop_replay
from tests.fixtures.report_goldens import render_metrics
from tests.test_report_loop_replay import _block, _record, _synthetic

_DATA = re.compile(r'<script type="application/json" id="lb-replay-data">(.*?)</script>', re.S)


def _page(record: dict[str, Any] | None = None) -> str:
    return render_loop_replay(_block(record))


def _report(record: dict[str, Any]) -> str:
    with tempfile.TemporaryDirectory() as tmp:
        metrics = MetricsStorage(tmp)._dict_to_metrics(record)
    return render_metrics(metrics)


def test_loop_report_has_the_replay_tab_and_container() -> None:
    html = _report(_record())
    assert ">Workload replay</button>" in html
    assert 'id="lb-view-replay"' in html
    assert 'id="lb-replay" class="loop"' in html


def test_render_is_byte_identical_run_to_run() -> None:
    assert _page() == _page()
    assert _report(_record()) == _report(_record())


def test_script_has_no_clock_or_random_source() -> None:
    assert "Date.now" not in _LOOP_JS
    assert "Math.random" not in _LOOP_JS
    assert "toLocale" not in _LOOP_JS
    html = _page()
    assert "Date.now" not in html and "Math.random" not in html


def test_data_block_cannot_close_its_script() -> None:
    block = _block()
    block["run_id"] = "</script><b>x"
    block["iterations"][0]["skipped"] = [
        {"stage": "tag", "reason": {"value": "</script><i>y", "path": "p", "basis": "b"}}
    ]
    html = render_loop_replay(block)
    assert "</script><b>" not in html and "</script><i>" not in html
    body = _DATA.search(html).group(1)
    assert json.loads(body)["run_id"] == "</script><b>x"
    assert "&lt;/script&gt;&lt;b&gt;x" in html


def test_strip_has_one_column_per_iteration_and_cards_list_all_ten_stages() -> None:
    html = _page()
    assert len(re.findall(r'<button type="button" class="it[ "]', html)) == 3
    assert re.findall(r'data-it="(\d+)"', html) == ["0", "1", "2"]
    cards = re.findall(r'<article class="step[^"]*" data-step="(\d+)".*?<h2>(.*?)</h2>', html)
    assert [t for _, t in cards] == [
        "Datagen",
        "Bronze",
        "Silver",
        "ML detect",
        "Gold",
        "Gates",
        "Tag",
        "Train",
        "Investigators",
        "Period close",
    ]
    assert len(_CARDS) == 10
    # Measurement cards take the dashed variant; business stages stay solid.
    meas = re.findall(r'<article class="step( meas)?"', html)
    assert meas.count(" meas") == 3


def test_scrubber_has_a_tick_per_iteration_band_start() -> None:
    html = _page()
    ticks = re.findall(r'<i style="--f:([0-9.]+)"></i>', html)
    block = _block()
    assert len(ticks) == 3
    for f, it in zip(ticks, block["iterations"], strict=True):
        assert float(f) == pytest.approx(it["band"]["start"] / block["duration"]["value"], abs=1e-5)


def test_extra_css_is_scoped_to_the_loop_page() -> None:
    from lakebench.reports import loop_replay

    for rule in loop_replay._LOOP_CSS.strip().splitlines():
        assert rule.startswith("#lb-replay.loop "), rule


def test_run_with_no_loop_record_gets_no_tab() -> None:
    record = _record()
    del record["end_time"]
    assert build_loop_replay(record) is None
    assert ">Workload replay</button>" not in _report(record)


def test_45_iteration_record_renders_within_the_size_bound() -> None:
    html = _page(_synthetic(45))
    assert len(re.findall(r'<button type="button" class="it[ "]', html)) == 45
    # About 9 KB per iteration (every value of the embedded block carries its
    # path and basis) plus a fixed 40 KB of styles and script: 45 iterations
    # measure 0.46 MB. The bound leaves a quarter of headroom for longer
    # reasons and would catch the block growing per cell.
    assert len(html.encode()) < 600_000
