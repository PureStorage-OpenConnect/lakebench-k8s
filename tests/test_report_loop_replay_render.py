"""The loop Workload replay page: markup, determinism and the report wiring.

The data block is checked in ``test_report_loop_replay.py``; these tests draw
it and read the page back.
"""

from __future__ import annotations

import json
import re
import tempfile
from typing import Any

from lakebench.metrics.storage import MetricsStorage
from lakebench.reports.loop_replay import (
    _COUNTERS,
    _DIAGRAM_CSS,
    _LOOP_JS,
    build_loop_replay,
    render_loop_replay,
)
from tests.fixtures.report_goldens import render_metrics
from tests.test_report_loop_replay import _block, _record, _synthetic

_DATA = re.compile(r'<script type="application/json" id="lb-replay-data">(.*?)</script>', re.S)


def _page(record: dict[str, Any] | None = None) -> str:
    return render_loop_replay(_block(record))


def _view(html: str) -> dict[str, Any]:
    return json.loads(_DATA.search(html).group(1))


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
    block["loop"]["failed_iteration"]["value"] = {"iteration": 4, "reason": "</script><i>y"}
    html = render_loop_replay(block)
    assert "</script><b>" not in html and "</script><i>" not in html
    view = _view(html)
    assert view["run_id"] == "</script><b>x"
    assert view["failed"] == {"iteration": 4, "reason": "</script><i>y"}
    assert "&lt;/script&gt;&lt;b&gt;x" in html


def test_rail_has_one_chip_per_iteration_and_the_counters_are_listed() -> None:
    html = _page()
    assert re.findall(r'<button type="button" class="chip[^"]*" data-i="(\d+)"', html) == [
        "0",
        "1",
        "2",
    ]
    assert 'data-i="end"' not in html
    labels = re.findall(r'<div class="ct" id="rp-ct-[a-z]+"><label>(.*?)</label>', html)
    assert labels == [label for _, label in _COUNTERS]


def test_a_failed_loop_gets_a_failed_chip() -> None:
    block = _block()
    block["loop"]["failed_iteration"]["value"] = {"iteration": 4, "reason": "datagen failed: x"}
    html = render_loop_replay(block)
    assert '<button type="button" class="chip fail" data-i="end"' in html
    assert "<b>k4</b><span>failed</span>" in html


def test_view_carries_each_iteration_window_and_value_from_the_block() -> None:
    block = _block()
    view = _view(render_loop_replay(block))
    assert view["duration"] == block["duration"]["value"]
    assert len(view["iterations"]) == len(block["iterations"])
    for it, src in zip(view["iterations"], block["iterations"], strict=True):
        assert it["band"] == [src["band"]["start"], src["band"]["end"]]
        assert it["k"] == src["k"]["value"]
        assert set(it["stages"]) == {s["stage"] for s in src["stages"]}
        # The trimmed fixture records no buckets and no funnel counts.
        assert it["store"] is None and it["funnel"] is None
    assert view["iterations"][0]["train"] is None
    train = view["iterations"][2]["train"]
    model = block["iterations"][2]["cards"]["model"]
    assert train["ap_c"] == model["ap_challenger"]["value"]
    assert train["promoted"] is False
    assert train["path"] == "cycles[2].loop.business.model"
    assert view["figures"] == 8


def test_view_reads_bucket_bytes_funnel_and_maintenance_operations() -> None:
    record = _record()
    cycle = record["cycles"][2]
    gold = next(j for j in cycle["jobs"] if j["job_type"] == "gold-finalize")
    gold["tm_ops"]["funnel"].update(alerts=100, cases=10, sars=2)
    system = cycle["loop"]["system"]
    system["maintenance"]["outcomes"] = [
        {"operations": [{"total": 19, "succeeded": 19}, {"total": 19, "succeeded": 3}]}
    ]
    system["storage"]["buckets"] = [
        {"layers": [layer], "physical_bytes": size}
        for layer, size in (("bronze", 3.0), ("silver", 2.0), ("gold", 1.0))
    ]
    system["storage"]["tables"] = [{"layer": "gold", "current_bytes": 0.5}]
    it = _view(_page(record))["iterations"][2]
    assert it["funnel"] == {
        "alerts": 100,
        "cases": 10,
        "sars": 2,
        "path": f"cycles[2].jobs[{cycle['jobs'].index(gold)}].tm_ops.funnel",
    }
    assert (it["maint"]["ok"], it["maint"]["ops"]) == (22, 38)
    assert it["store"]["disk"] == {"bronze": 3.0, "silver": 2.0, "gold": 1.0}
    assert it["store"]["cur"] == {"bronze": None, "silver": None, "gold": 0.5}


def test_diagram_css_is_scoped_to_the_loop_page() -> None:
    for rule in _DIAGRAM_CSS.strip().splitlines():
        if rule.startswith("@keyframes"):
            continue
        selectors = rule.split("{", 1)[0] if not rule.startswith("@") else rule.split("{")[1]
        for selector in selectors.split(","):
            assert selector.strip().startswith("#lb-replay.loop"), rule


def test_training_css_stays_scoped_to_the_loop_page() -> None:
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
    assert len(re.findall(r'<button type="button" class="chip', html)) == 45
    # About 1.4 KB per iteration of the compact view plus a fixed 30 KB of
    # styles and script: 45 iterations measure 94 KB. The bound leaves room
    # for longer reasons and would catch the view growing per iteration.
    assert len(html.encode()) < 150_000
