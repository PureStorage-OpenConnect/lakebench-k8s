"""The loop replay data block: every value is a recorded or derived field.

``build_loop_replay`` reads the run record only. These tests build the block
from a trimmed copy of a real twelve-iteration run (three iterations kept) and
from synthetic edits of it, and check each figure against the record by hand.
"""

from __future__ import annotations

import copy
import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from lakebench.metrics.loop_record import loop_table_rows
from lakebench.reports.loop_replay import LOOP_REPLAY_VERSION, build_loop_replay
from lakebench.reports.replay import build_replay

_FIXTURE = Path(__file__).parent / "fixtures" / "loop_replay_record.json"
_STAGES = ("bronze-verify", "silver-build", "ml-detect", "gold-finalize", "tag", "train")
_ISO = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}")


def _record() -> dict[str, Any]:
    return json.loads(_FIXTURE.read_text())


def _block(record: dict[str, Any] | None = None) -> dict[str, Any]:
    block = build_loop_replay(record if record is not None else _record())
    assert block is not None
    return block


def _walk(node: Any, path: str = "$"):
    """Every dict of the block with where it was found."""
    if isinstance(node, dict):
        yield path, node
        for key, value in node.items():
            yield from _walk(value, f"{path}.{key}")
    elif isinstance(node, list):
        for n, value in enumerate(node):
            yield from _walk(value, f"{path}[{n}]")


def _lookup(record: Any, path: str) -> Any:
    """The record value at a block path, raising KeyError/IndexError when it
    is not there. Written apart from the builder's own walker."""
    node = record
    for part in path.split("."):
        match = re.fullmatch(r"([^\[\]]+)((?:\[\d+\])*)", part)
        assert match, part
        node = node[match.group(1)]
        for idx in re.findall(r"\[(\d+)\]", match.group(2)):
            node = node[int(idx)]
    return node


def _shift(node: Any, seconds: float) -> Any:
    """A copy of *node* with every ISO timestamp moved by *seconds*."""
    if isinstance(node, dict):
        return {k: _shift(v, seconds) for k, v in node.items()}
    if isinstance(node, list):
        return [_shift(v, seconds) for v in node]
    if isinstance(node, str) and _ISO.match(node):
        stamp = datetime.fromisoformat(node.replace("Z", "+00:00")) + timedelta(seconds=seconds)
        return stamp.isoformat().replace("+00:00", "Z" if node.endswith("Z") else "+00:00")
    return node


def _synthetic(n: int) -> dict[str, Any]:
    """A record with *n* iterations: the fixture's last iteration repeated an
    hour apart, numbered 1..n, with the run end moved after the last."""
    rec = _record()
    template = rec["cycles"][-1]
    rec["cycles"] = []
    for i in range(n):
        cycle = _shift(template, 3600.0 * i)
        cycle["cycle_index"] = i
        cycle["loop"]["k"] = i + 1
        rec["cycles"].append(cycle)
    shift = 3600.0 * (n - 1)
    rec["jobs"], rec["io"] = _shift(rec["jobs"], shift), _shift(rec["io"], shift)
    last_end = datetime.fromisoformat(rec["cycles"][-1]["loop"]["window"]["end"])
    rec["end_time"] = (last_end + timedelta(hours=5)).isoformat()
    return rec


def test_block_has_the_documented_shape() -> None:
    block = _block()
    assert list(block) == [
        "version",
        "kind",
        "mode",
        "run_id",
        "duration",
        "pre_loop",
        "iterations",
        "run_end",
        "loop",
        "not_shown",
    ]
    assert block["version"] == LOOP_REPLAY_VERSION == 1
    assert block["kind"] == "loop"
    assert len(block["iterations"]) == 3
    assert [it["k"]["value"] for it in block["iterations"]] == [1, 2, 6]


def test_segment_seconds_equal_the_iteration_record() -> None:
    record = _record()
    for it, cycle in zip(_block(record)["iterations"], record["cycles"], strict=True):
        stages = cycle["loop"]["stages"]
        for seg in it["stages"]:
            assert seg["seconds"]["value"] == stages[seg["stage"]]["seconds"]
            assert seg["end"] - seg["start"] == pytest.approx(seg["seconds"]["value"], abs=0.01)
            assert seg["basis"] == "derived: start is end minus recorded elapsed"
        # A stage the iteration ran has a segment; the others have none.
        ran = {s["stage"] for s in it["stages"]}
        assert ran == {s for s in _STAGES if s in stages}


def test_segments_come_from_the_cycle_jobs_not_the_pipeline_stages() -> None:
    record = _record()
    record["pipeline_benchmark"]["stages"] = [
        {"stage_name": "gold", "start_time": "2020-01-01T00:00:00+00:00"}
    ]
    assert _block(record) == _block()


def test_every_path_resolves_in_the_record() -> None:
    record = _record()
    checked = 0
    for where, node in _walk(_block(record)):
        if "path" not in node or "basis" not in node:
            continue
        if node["basis"].startswith("NR"):
            continue
        for path in [node["path"], *node.get("sources", [])]:
            _lookup(record, path)
            checked += 1
        kind = node["basis"].split(":")[0]
        assert kind in ("recorded", "derived", "not timed"), where
        if node["basis"] == "recorded" and "value" in node:
            assert _lookup(record, node["path"]) == node["value"], where
    assert checked > 150


def test_gold_never_overlaps_ml_detect() -> None:
    record = _record()
    cycle = record["cycles"][2]
    jobs = {j["job_type"]: j for j in cycle["jobs"]}
    # The recorded start of gold-finalize is before ml-detect ends, so the two
    # stages overlap as recorded. The derived windows do not.
    assert jobs["gold-finalize"]["start_time"] < jobs["loop-ml-detect"]["end_time"]
    segs = {s["stage"]: s for s in _block(record)["iterations"][2]["stages"]}
    assert segs["gold-finalize"]["start"] >= segs["ml-detect"]["end"]
    for it in _block(record)["iterations"]:
        by = {s["stage"]: s for s in it["stages"]}
        if "ml-detect" in by:
            assert by["gold-finalize"]["start"] >= by["ml-detect"]["end"]


def test_block_is_identical_when_built_twice_and_does_not_touch_the_record() -> None:
    record = _record()
    before = copy.deepcopy(record)
    first, second = _block(record), _block(record)
    assert first == second
    assert json.dumps(first) == json.dumps(second)
    assert record == before


def test_block_is_json_serialisable() -> None:
    block = _block()
    assert json.loads(json.dumps(block, allow_nan=False)) == block


def test_other_modes_have_no_loop_block() -> None:
    for mode in ("batch", "sustained", "continuous"):
        record = _record()
        record["pipeline_benchmark"]["pipeline_mode"] = mode
        assert build_loop_replay(record) is None


def test_invalid_times_have_no_block() -> None:
    for fields in (
        {"start_time": None},
        {"end_time": "not a time"},
        {"end_time": _record()["start_time"]},
    ):
        assert build_loop_replay({**_record(), **fields}) is None


def test_the_batch_replay_still_has_no_profile_for_a_loop_record() -> None:
    assert build_replay(_record()) is None


def test_newest_month_matches_the_loop_table() -> None:
    record = _record()
    cycles = [
        SimpleNamespace(loop=c["loop"], jobs=[SimpleNamespace(**j) for j in c["jobs"]])
        for c in record["cycles"]
    ]
    _, rows, _ = loop_table_rows(cycles)
    block = _block(record)
    assert [it["newest_month"]["value"] for it in block["iterations"]] == [r[1] for r in rows]
    assert block["iterations"][2]["newest_month"]["value"] == "2022-09"


def test_iteration_values_match_the_record() -> None:
    record = _record()
    it = _block(record)["iterations"][2]
    loop = record["cycles"][2]["loop"]
    cards = it["cards"]
    gold = next(j for j in record["cycles"][2]["jobs"] if j["job_type"] == "gold-finalize")
    assert it["history_rows"]["value"] == loop["history_rows"]
    assert (it["status"]["value"], it["reason"]["value"]) == ("pass", None)
    assert it["band"]["start"] < it["band"]["end"]
    assert cards["rows"]["value"] == 93353639
    assert cards["alerts_total"]["value"] == sum(loop["business"]["alerts"].values())
    assert cards["alerts_total"]["basis"].startswith("derived")
    assert cards["alerts_ml"]["value"] == 22540
    assert cards["escalations"]["value"] == gold["tm_ops"]["funnel"]["escalated"]
    assert cards["pending"]["value"] == gold["tm_ops"]["alerts_by_disposition"]["pending_l1"]
    assert cards["ml_only_escalations"]["value"] == 2460
    assert cards["model"]["promoted"]["value"] is False
    assert cards["model"]["version_in_production"]["value"] == "v2"
    assert cards["model"]["ap_challenger"]["value"] == 0.168
    assert cards["model"]["train_months"]["basis"].startswith("NR")
    assert cards["storage"]["tags_live"]["value"] == 6
    assert cards["storage"]["layers"]["silver"]["current_bytes"]["value"] == 35802051487.0
    assert cards["storage"]["unknown"] is None
    assert cards["platform"]["status"] == "present"
    norm = loop["system"]["normalised"]
    assert (
        cards["headline"]["business_seconds_per_mrow"]["value"] == norm["business_seconds_per_mrow"]
    )
    assert cards["headline"]["investigator_p50_s"]["value"] == 11.99
    assert set(cards["headline"]) == {
        "business_seconds_per_mrow",
        "business_seconds",
        "investigator_p50_s",
        "maintenance_s_per_gb",
        "metadata_bytes_per_gb",
    }


def test_funnel_maintenance_operations_and_layer_bytes() -> None:
    record = _record()
    cycle = record["cycles"][2]
    gold_ix = next(n for n, j in enumerate(cycle["jobs"]) if j["job_type"] == "gold-finalize")
    cycle["jobs"][gold_ix]["tm_ops"]["funnel"].update(alerts=100, cases=10, sars=2)
    system = cycle["loop"]["system"]
    system["maintenance"]["outcomes"] = [
        {"operations": [{"total": 19, "succeeded": 19}]},
        {"operations": [{"total": 19, "succeeded": 3}]},
    ]
    system["storage"]["buckets"] = [
        {"layers": ["bronze"], "physical_bytes": 300.0},
        {"layers": ["silver"], "physical_bytes": 200.0},
        {"layers": ["gold"], "physical_bytes": 50.0},
        {"layers": ["gold"], "physical_bytes": 25.0},
    ]
    system["storage"]["tables"] = [
        {"layer": "bronze", "current_bytes": 290.0},
        {"layer": "gold", "current_bytes": 10.0},
        {"layer": "gold", "current_bytes": 5.0},
    ]
    it = _block(record)["iterations"][2]
    funnel = it["cards"]["funnel"]
    assert {k: c["value"] for k, c in funnel.items()} == {"alerts": 100, "cases": 10, "sars": 2}
    assert funnel["sars"]["path"] == f"cycles[2].jobs[{gold_ix}].tm_ops.funnel.sars"
    ops = it["close"]["maintenance_ops"]
    assert (ops["succeeded"]["value"], ops["total"]["value"]) == (22, 38)
    assert ops["total"]["basis"].startswith("derived")
    layers = it["cards"]["storage"]["layers"]
    got = {k: (v["bucket_bytes"]["value"], v["live_bytes"]["value"]) for k, v in layers.items()}
    # Silver has a bucket but no table listed, so its live bytes are NR.
    assert got == {"bronze": (300.0, 290.0), "silver": (200.0, None), "gold": (75.0, 15.0)}
    assert layers["silver"]["live_bytes"]["basis"].startswith("NR")


def test_a_bucket_shared_by_two_layers_counts_for_neither() -> None:
    record = _record()
    system = record["cycles"][2]["loop"]["system"]
    system["storage"]["buckets"] = [
        {"layers": ["bronze"], "physical_bytes": 300.0},
        {"layers": ["silver", "gold"], "physical_bytes": 250.0},
    ]
    layers = _block(record)["iterations"][2]["cards"]["storage"]["layers"]
    assert layers["bronze"]["bucket_bytes"]["value"] == 300.0
    assert layers["silver"]["bucket_bytes"]["value"] is None
    assert layers["gold"]["bucket_bytes"]["value"] is None


def test_first_iteration_has_no_model_and_no_ml_alerts() -> None:
    it = _block()["iterations"][0]
    assert it["cards"]["alerts_ml"]["basis"].startswith("NR")
    assert all(c["basis"].startswith("NR") for c in it["cards"]["model"].values())
    assert {s["stage"] for s in it["stages"]} == {
        "bronze-verify",
        "silver-build",
        "gold-finalize",
        "tag",
    }
    assert it["close"]["reproduce"]["status"] == "skipped"


def test_datagen_pre_loop_investigators_close_and_gates() -> None:
    block = _block()
    it = block["iterations"][2]
    segs = {s["stage"]: s for s in it["stages"]}
    assert block["pre_loop"]["start"] == 0.0
    assert block["pre_loop"]["end"] == block["iterations"][0]["datagen"]["start"]
    assert it["datagen"]["basis"] == "recorded"
    assert it["datagen"]["end"] <= segs["bronze-verify"]["start"] + 0.01
    inv = it["investigators"]
    assert inv["basis"] == "recorded"
    assert (inv["sessions_run"]["value"], inv["sessions_requested"]["value"]) == (8, 8)
    close = it["close"]
    assert close["start"] == inv["end"]
    assert close["end"] == it["band"]["end"]
    assert close["maintenance_s"]["value"] == 62.45
    assert close["reproduce"]["status"] == "ran"
    assert close["storage"]["basis"].startswith("NR")
    assert it["gates"]["at"] == segs["gold-finalize"]["end"]
    assert it["gates"]["status"]["value"] == "pass"


def test_run_end_and_loop_level() -> None:
    record = _record()
    block = _block(record)
    windows = block["run_end"]["benchmark"]["windows"]
    assert len(windows) == len(record["io"]["intervals"]) == 12
    assert all(w["start"] < w["end"] for w in windows)
    cleanup = block["run_end"]["cleanup"]
    assert cleanup["seconds"]["value"] == 84.3
    assert cleanup["status"]["value"] == "pass"
    assert cleanup["end"] - cleanup["start"] == pytest.approx(84.3, abs=0.01)
    assert block["run_end"]["planted_scoring"]["timed"] is False
    assert block["loop"]["status"]["value"] == "pass"
    assert block["loop"]["failed_iteration"]["value"] is None
    assert set(block["loop"]["summary"]) == set(record["loop"]["summary"])
    assert [s["lane"] for s in block["not_shown"]] == ["storage rate"]
    assert "storage" not in block


def test_failed_iteration_has_no_close_and_later_stages_are_absent() -> None:
    record = _record()
    cycle = record["cycles"][2]
    cycle["jobs"] = [j for j in cycle["jobs"] if j["job_type"] not in ("loop-tag", "loop-train")]
    gold = next(j for j in cycle["jobs"] if j["job_type"] == "gold-finalize")
    gold["success"], gold["error_message"] = False, "boom"
    loop = cycle["loop"]
    for name in ("tag", "train", "gates"):
        loop["stages"].pop(name)
    loop["stages"]["gold-finalize"].update(status="fail", reason="boom")
    loop["status"], loop["reason"] = "fail", "boom"
    loop["system"] = {}
    record["loop"].update({"status": "fail", "failed_iteration": 6})
    block = _block(record)
    it = block["iterations"][2]
    assert it["close"] is None
    assert {s["stage"] for s in it["stages"]}.isdisjoint({"tag", "train"})
    failed = it["stages"][-1]
    assert failed["stage"] == "gold-finalize"
    assert failed["status"]["value"] == "fail"
    assert failed["reason"]["value"] == "boom"
    assert it["status"]["value"] == "fail"
    assert it["reason"]["value"] == "boom"
    assert it["gates"]["status"]["basis"].startswith("NR")
    assert it["gates"]["at"] is None
    assert it["investigators"]["start"] is None
    assert it["cards"]["storage"]["layers"]["gold"]["physical_bytes"]["basis"].startswith("NR")
    assert block["loop"]["failed_iteration"]["value"] == 6


def test_cycle_without_a_loop_block_draws_its_jobs_and_datagen() -> None:
    record = _record()
    record["cycles"][1].pop("loop")
    it = _block(record)["iterations"][1]
    assert it["has_record"] is False
    assert it["note"] == "no iteration record"
    assert it["datagen"]["start"] is not None
    assert [s["stage"] for s in it["stages"]] == [
        "bronze-verify",
        "silver-build",
        "gold-finalize",
        "tag",
        "train",
    ]
    assert it["stages"][0]["seconds"]["basis"].startswith("derived")
    assert "cards" not in it and "k" not in it


def test_cycle_with_a_null_loop_block() -> None:
    record = _record()
    record["cycles"][1]["loop"] = None
    assert _block(record)["iterations"][1]["has_record"] is False


def test_unknown_loop_status_after_an_early_stop() -> None:
    record = _record()
    record["loop"] = {"status": "unknown"}
    record["cycles"] = record["cycles"][:1]
    block = _block(record)
    assert block["loop"]["status"]["value"] == "unknown"
    assert block["loop"]["failed_iteration"]["basis"].startswith("NR")
    assert block["loop"]["summary"] == {}
    assert len(block["iterations"]) == 1


def test_run_with_no_cycles_and_no_cleanup() -> None:
    record = _record()
    record.update(cycles=[], jobs=[], io={}, loop={})
    block = _block(record)
    assert block["iterations"] == []
    assert block["pre_loop"]["basis"].startswith("NR")
    assert block["run_end"]["benchmark"]["windows"] == []
    assert block["run_end"]["cleanup"]["start"] is None


def test_missing_investigators_move_the_close_to_the_last_job() -> None:
    record = _record()
    loop = record["cycles"][2]["loop"]
    loop["system"]["investigators"] = {"status": "unknown", "reason": "no sessions ran"}
    loop["system"].pop("investigator_p50_s")
    it = _block(record)["iterations"][2]
    assert it["investigators"]["start"] is None
    assert it["investigators"]["p50_s"]["basis"].startswith("NR")
    assert it["investigators"]["reason"]["value"] == "no sessions ran"
    last = max(s["end"] for s in it["stages"])
    assert it["close"]["start"] == last
    assert it["close"]["sources"][0].endswith(".end_time")


def test_platform_absent_and_storage_unknown() -> None:
    record = _record()
    system = record["cycles"][2]["loop"]["system"]
    system["platform"] = {"absent": "observability is off"}
    system["storage"] = {"status": "unknown", "reason": "no listing"}
    cards = _block(record)["iterations"][2]["cards"]
    assert cards["platform"]["status"] == "absent"
    assert cards["platform"]["reason"] == "observability is off"
    assert cards["storage"]["unknown"] == "no listing"
    assert cards["storage"]["tags_live"]["basis"].startswith("NR")
    system.pop("platform")
    assert _block(record)["iterations"][2]["cards"]["platform"]["status"] == "NR"


def test_job_with_no_end_time_has_no_window() -> None:
    record = _record()
    for job in record["cycles"][2]["jobs"]:
        if job["job_type"] == "loop-train":
            job["end_time"] = None
    seg = next(s for s in _block(record)["iterations"][2]["stages"] if s["stage"] == "train")
    assert seg["start"] is None and seg["end"] is None
    assert seg["basis"].startswith("NR")
    assert seg["seconds"]["value"] == 458.17


def test_a_skipped_stage_is_listed_with_its_reason() -> None:
    record = _record()
    loop = record["cycles"][2]["loop"]
    loop["stages"]["train"] = {"status": "skipped", "seconds": None, "reason": "no new month"}
    skipped = _block(record)["iterations"][2]["skipped"]
    assert skipped == [
        {
            "stage": "train",
            "reason": {
                "value": "no new month",
                "path": "cycles[2].loop.stages.train.reason",
                "basis": "recorded",
            },
        }
    ]


@pytest.mark.parametrize("n", [3, 45])
def test_many_iterations_build_in_order(n: int) -> None:
    record = _synthetic(n)
    block = _block(record)
    assert [it["k"]["value"] for it in block["iterations"]] == list(range(1, n + 1))
    starts = [it["stages"][0]["start"] for it in block["iterations"]]
    assert starts == sorted(starts)
    for it in block["iterations"]:
        assert it["close"] is not None
        assert it["stages"][0]["start"] >= 0


def test_forty_five_iterations_stay_under_the_size_bound() -> None:
    # The block is embedded in the report page. The three-iteration fixture
    # measures about 8.5 KB per iteration compact, so 45 iterations come to
    # about 380 KB; the bound leaves a fifth of headroom and stays well under
    # a megabyte.
    block = _block(_synthetic(45))
    size = len(json.dumps(block, separators=(",", ":")))
    assert size < 460_000, size
    assert size / 45 < 10_000
