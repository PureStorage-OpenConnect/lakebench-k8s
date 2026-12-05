"""The loop run's console view: rows as iterations end, and the live panel."""

from __future__ import annotations

import io
import types

import pytest
from rich.console import Console

from lakebench.cli import _loop_view as view_mod
from lakebench.cli._loop_view import LoopView, clock, expected_stages, live_wanted, sparkline
from lakebench.metrics.loop_record import loop_table_lines


def _month(k: int) -> str:
    """The last complete month of iteration *k*'s data, ``YYYY-MM``."""
    n = 2022 * 12 + 2 + k
    return f"{n // 12}-{n % 12 + 1:02d}"


def _label(k: int) -> str:
    """The month iteration *k*'s row shows: the one after its last complete
    month."""
    return _month(k + 1)


def _cycle(k: int, *, rows: float = 1.5e6, per_mrow: float | None = None) -> types.SimpleNamespace:
    """An iteration's cycle with a loop record carrying the headline values."""
    return types.SimpleNamespace(
        jobs=[],
        loop={
            "k": k,
            "history_rows": rows,
            "months": {"complete": [f"{_month(k)}-01T00:00:00"]},
            "system": {
                "normalised": {
                    "business_seconds_per_mrow": 100.0 - k if per_mrow is None else per_mrow,
                    "maintenance_s_per_gb": 2.0,
                    "metadata_bytes_per_gb": 5e6,
                },
                "spark": {"business_seconds": 140.0 + k},
                "investigator_p50_s": 3.5,
            },
        },
    )


def _console(width: int = 140, *, terminal: bool = False) -> Console:
    return Console(file=io.StringIO(), width=width, force_terminal=terminal, color_system=None)


def _text(renderable, width: int = 140) -> str:
    out = _console(width)
    out.print(renderable)
    return out.file.getvalue()


class Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


# -- helpers ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("values", "line"),
    [
        pytest.param([1.0, 2.0, 3.0], "▁▅█", id="rises"),
        pytest.param([3.0, None, 1.0], "█ ▁", id="unmeasured-is-a-space"),
        pytest.param([2.0, 2.0], "▄▄", id="flat-is-the-middle"),
        pytest.param([None, None], "", id="nothing-measured"),
        pytest.param([], "", id="empty"),
    ],
)
def test_sparkline(values, line):
    assert sparkline(values) == line


@pytest.mark.parametrize(
    ("seconds", "text"),
    [(0, "0s"), (41.9, "41s"), (130, "2m10s"), (3725, "1h02m"), (-3, "0s")],
)
def test_clock(seconds, text):
    assert clock(seconds) == text


def test_ml_detect_runs_from_the_third_iteration_and_train_from_the_second():
    assert "train" not in expected_stages(1)
    assert "ml-detect" not in expected_stages(2)
    assert expected_stages(2).index("train") > expected_stages(2).index("tag")
    third = expected_stages(3)
    assert third.index("silver-build") < third.index("ml-detect") < third.index("gold-finalize")


# -- rows as iterations end -----------------------------------------------------


def test_each_iteration_prints_its_row_and_the_header_only_once():
    console = _console()
    view = LoopView(console, 3)
    cycles = [_cycle(1), _cycle(2)]
    for c in cycles:
        view.iteration_done(c)
    printed = console.file.getvalue().splitlines()
    header, *rows = loop_table_lines(cycles)
    assert printed == ["", "Loop iterations", header, *rows]


def test_an_iteration_without_a_record_prints_nothing():
    console = _console()
    view = LoopView(console, 3)
    view.iteration_done(types.SimpleNamespace(jobs=[], loop={}))
    assert console.file.getvalue() == ""
    assert view.cycles == []


# -- the panel ------------------------------------------------------------------


def test_the_stage_strip_shows_done_running_failed_and_pending_stages():
    now = Clock()
    view = LoopView(_console(), 12, now=now)
    view.begin_iteration(3)
    view.stage("datagen")
    now.t = 62
    view.stage("bronze-verify")
    now.t = 192
    view.stage("loop-ml-detect")
    view.detail("6 executors")
    now.t = 233
    drawn = _text(view)
    assert "Loop  iteration 3 of 12" in drawn
    assert "● datagen 1m02s" in drawn
    assert "● bronze-verify 2m10s" in drawn
    # The loop app shows without its prefix, with its detail while it runs.
    assert "ml-detect 41s 6 executors" in drawn
    assert "○ gold-finalize" in drawn
    assert "○ train" in drawn
    view.fail()
    drawn = _text(view)
    assert "x ml-detect 41s" in drawn
    assert "6 executors" not in drawn


def test_a_new_stage_ends_the_one_before_it():
    now = Clock()
    view = LoopView(_console(), 2, now=now)
    view.begin_iteration(1)
    view.stage("datagen")
    now.t = 10
    view.stage("bronze-verify")
    assert [(s.name, s.ended) for s in view.stages] == [("datagen", 10), ("bronze-verify", None)]


def test_the_panel_draws_the_table_only_where_it_fits():
    view = LoopView(_console(), 4)
    for k in (1, 2, 3):
        view.iteration_done(_cycle(k))
    header = loop_table_lines([_cycle(1)])[0].split()[0]
    wide = _text(view, view_mod.TABLE_MIN_WIDTH)
    narrow = _text(view, view_mod.TABLE_MIN_WIDTH - 1)
    assert "rows M" in wide and header in wide
    assert "rows M" not in narrow
    # The curves are drawn at either width.
    assert "s/Mrow" in narrow


def test_the_panel_keeps_the_latest_rows():
    view = LoopView(_console(), 20)
    for k in range(1, view_mod.PANEL_ROWS + 3):
        view.iteration_done(_cycle(k))
    drawn = _text(view)
    assert "2 earlier iterations above" in drawn
    assert _label(1) not in drawn and _label(2) not in drawn
    assert _label(3) in drawn and _label(view_mod.PANEL_ROWS + 2) in drawn


def test_the_curves_start_at_the_second_iteration():
    view = LoopView(_console(), 4)
    view.iteration_done(_cycle(1, per_mrow=500.0))
    assert "curves from iteration 2" not in _text(view)
    view.iteration_done(_cycle(2, per_mrow=90.0))
    view.iteration_done(_cycle(3, per_mrow=80.0))
    line = next(x for x in _text(view).splitlines() if x.strip("│ ").startswith("s/Mrow "))
    # Iteration 1's 500 is left out: 90 then 80 is a fall, the last value shown.
    assert "█▁" in line
    assert "80.0" in line


# -- the live panel -------------------------------------------------------------


def test_a_view_on_a_pipe_or_under_json_draws_no_panel(monkeypatch):
    from lakebench.cli import _json

    tty = _console(terminal=True)
    assert live_wanted(tty, tty) is True
    assert live_wanted(_console(), tty) is False
    assert live_wanted(tty, _console()) is False
    monkeypatch.setattr(_json, "active", lambda: True)
    assert live_wanted(tty, tty) is False


def test_the_live_panel_starts_with_the_first_iteration_and_stops_once():
    console = _console(terminal=True)
    view = LoopView(console, 2, live=True)
    view.begin_iteration(1)
    live = view._live
    assert live is not None and live.is_started
    view.begin_iteration(2)
    assert view._live is live
    view.stop()
    assert view._live is None and not live.is_started
    view.stop()
    assert "Loop  iteration 2 of 2" in console.file.getvalue()


def test_standard_error_lines_print_above_the_live_panel_while_it_is_up():
    # A second console on standard error writes past rich's redirect: each
    # line left a copy of the panel behind and the redraw painted over it.
    console = _console(terminal=True)
    err = _console(terminal=True)
    view = LoopView(console, 2, live=True, err_console=err)
    view.begin_iteration(1)
    err.print("Datagen slice 2/60: x to y")
    view.stop()
    assert "Datagen slice 2/60: x to y" in console.file.getvalue()
    assert err.file.getvalue() == ""
    err.print("after the panel")
    assert err.file.getvalue() == "after the panel\n"


def test_a_view_without_live_never_starts_a_panel():
    view = LoopView(_console(terminal=True), 2)
    view.begin_iteration(1)
    assert view._live is None
    view.stop()
