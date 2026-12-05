"""What a loop run shows on the console while it runs.

Every loop run prints its loop table one row at a time, as each iteration
ends, so the table grows in the scrollback during the run and not only after
the scorecard. When both standard output and standard error are terminals
(and ``--json`` is off), a live panel also stays at the bottom of the screen:
the iteration and its stages so far, the loop table's latest rows and the
headline curves. The stage lines print above it as they do without it.

The view only reads what the run has already recorded. It submits nothing and
measures nothing, so a run's numbers are the same with or without it.
"""

from __future__ import annotations

import io
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from rich.ansi import AnsiDecoder
from rich.columns import Columns
from rich.console import Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from lakebench.metrics.loop_record import HEADLINE_PATHS, loop_table_lines, loop_table_rows

#: The stages of one iteration in the order they run. ``ml-detect`` runs from
#: the third iteration, ``train`` from the second; a stage that starts and is
#: not listed here is shown where it ran.
STAGES = (
    "datagen",
    "bronze-verify",
    "silver-build",
    "ml-detect",
    "gold-finalize",
    "gates",
    "tag",
    "train",
    "investigate",
    "close",
)

#: The loop table column each headline curve is labelled with.
CURVE_LABELS = {
    "business_seconds_per_mrow": "s/Mrow",
    "business_seconds": "biz s",
    "investigator_p50_s": "inv p50",
    "maintenance_s_per_gb": "maint s/GB",
    "metadata_bytes_per_gb": "meta/GB",
}

#: How many of the loop table's latest rows the panel shows.
PANEL_ROWS = 8

#: The narrowest terminal the panel draws the loop table on; narrower, the
#: rows printed above it are the table.
TABLE_MIN_WIDTH = 112

_BLOCKS = "▁▂▃▄▅▆▇█"
_SPIN = "◐◓◑◒"
_DONE = "●"
_PENDING = "○"


def stage_label(name: str) -> str:
    """The name a stage is shown with: a loop app without its ``loop-``
    prefix."""
    return name.removeprefix("loop-")


def expected_stages(k: int) -> list[str]:
    """The stages iteration *k* runs, in order."""
    skip = {"ml-detect"} if k < 3 else set()
    if k < 2:
        skip.add("train")
    return [s for s in STAGES if s not in skip]


def clock(seconds: float) -> str:
    """A duration as ``41s``, ``2m10s`` or ``1h02m``."""
    s = max(0, int(seconds))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m{s % 60:02d}s"
    return f"{s // 3600}h{(s % 3600) // 60:02d}m"


def sparkline(values: Sequence[float | None]) -> str:
    """One block character per value, scaled between the smallest and the
    largest; a value that was not measured is a space."""
    known = [v for v in values if v is not None]
    if not known:
        return ""
    low, high = min(known), max(known)
    top = len(_BLOCKS) - 1
    out = []
    for v in values:
        if v is None:
            out.append(" ")
        elif high == low:
            out.append(_BLOCKS[top // 2])
        else:
            out.append(_BLOCKS[round((v - low) / (high - low) * top)])
    return "".join(out)


def _dig(record: Mapping[str, Any], path: Sequence[str]) -> float | None:
    value: Any = record
    for key in path:
        if not isinstance(value, Mapping):
            return None
        value = value.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def live_wanted(console: Any, err_console: Any) -> bool:
    """Whether a live panel can be drawn: both streams are terminals that
    can move the cursor, and no JSON document is being written."""
    from lakebench.cli import _json

    if _json.active():
        return False
    return all(c.is_terminal and not c.is_dumb_terminal for c in (console, err_console))


class _ThroughLive(io.TextIOBase):
    """A stream whose lines print through the live panel's console, above the
    panel.

    Rich's ``redirect_stderr`` does not cover another ``Console`` on standard
    error: a console unwraps the redirect and writes to the terminal itself,
    so its lines land inside the panel's last drawing, the next redraw paints
    over them and the panel is left behind once per line.
    """

    def __init__(self, console: Any, file: Any) -> None:
        self._console = console
        self._file = file
        self._partial = ""
        self._decoder = AnsiDecoder()

    def write(self, text: str) -> int:
        *lines, self._partial = (self._partial + text).split("\n")
        if lines:
            self._console.print(
                Text("\n").join(self._decoder.decode_line(line) for line in lines),
                soft_wrap=True,
            )
        return len(text)

    def flush(self) -> None:
        if self._partial:
            self._console.print(self._decoder.decode_line(self._partial), soft_wrap=True)
            self._partial = ""

    def isatty(self) -> bool:
        return bool(self._file.isatty())

    def fileno(self) -> int:
        return int(self._file.fileno())


@dataclass
class _Stage:
    name: str
    started: float
    ended: float | None = None
    failed: bool = False
    detail: str = ""


class LoopView:
    """The loop run's console view. :meth:`stage` marks a stage started (and
    the one before it done), :meth:`iteration_done` prints the iteration's
    table row, :meth:`stop` ends the live panel. With ``live`` False only the
    rows print."""

    def __init__(
        self,
        console: Any,
        total: int,
        *,
        live: bool = False,
        err_console: Any = None,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        self.console = console
        #: The standard error console, whose lines go through the panel's
        #: console while the panel is up.
        self.err_console = err_console
        self._err_file: Any = None
        self.total = total
        self.live = live
        self._now = now
        self._began = now()
        self._live: Live | None = None
        self._header_printed = False
        self.k = 0
        self.stages: list[_Stage] = []
        self.cycles: list[Any] = []

    # -- events ---------------------------------------------------------------

    def begin_iteration(self, k: int) -> None:
        self.k = k
        self.stages = []
        if self.live and self._live is None:
            self._live = Live(
                self,
                console=self.console,
                refresh_per_second=2,
                transient=False,
                redirect_stdout=True,
                redirect_stderr=True,
            )
            self._live.start()
            if self.err_console is not None:
                self._err_file = self.err_console._file
                self.err_console.file = _ThroughLive(self.console, self.err_console.file)

    def stage(self, name: str) -> None:
        now = self._now()
        self._finish_running(now)
        self.stages.append(_Stage(stage_label(name), now))

    def detail(self, text: str) -> None:
        if self.stages and self.stages[-1].ended is None:
            self.stages[-1].detail = text

    def fail(self) -> None:
        """Mark the running stage failed."""
        if self.stages and self.stages[-1].ended is None:
            self.stages[-1].ended = self._now()
            self.stages[-1].failed = True

    def iteration_done(self, cycle: Any) -> None:
        """Print the iteration's row of the loop table (the header before the
        first) and add it to the panel."""
        self._finish_running(self._now())
        if not getattr(cycle, "loop", None):
            return
        self.cycles.append(cycle)
        lines = loop_table_lines([cycle])
        if len(lines) < 2:
            return
        if not self._header_printed:
            self.console.print()
            self.console.print("[bold]Loop iterations[/bold]")
            self.console.print(lines[0], markup=False, highlight=False, soft_wrap=True)
            self._header_printed = True
        self.console.print(lines[1], markup=False, highlight=False, soft_wrap=True)

    def stop(self) -> None:
        """End the live panel, leaving its last drawing on the screen."""
        if self._live is not None:
            live, self._live = self._live, None
            if self.err_console is not None:
                self.err_console.file.flush()
                self.err_console.file = self._err_file
            live.stop()

    def _finish_running(self, now: float) -> None:
        if self.stages and self.stages[-1].ended is None:
            self.stages[-1].ended = now

    # -- drawing --------------------------------------------------------------

    def __rich_console__(self, console: Any, options: Any) -> Any:
        yield self.panel(options.max_width)

    def panel(self, width: int) -> Panel:
        """The panel as it stands, for a terminal *width* columns wide."""
        now = self._now()
        parts: list[Any] = [self._strip(now)]
        table = self._table() if width >= TABLE_MIN_WIDTH else None
        if table is not None:
            parts.extend([Text(), table])
        curves = self._curves()
        if curves is not None:
            note = "curves from iteration 2; iteration 1 carries the starting history"
            parts.extend([Text(), curves, Text(note, style="dim")])
        title = f"Loop  iteration {self.k} of {self.total}  {clock(now - self._began)} elapsed"
        return Panel(Group(*parts), title=title, title_align="left", border_style="cyan")

    def _strip(self, now: float) -> Columns:
        stages = list(self.stages)
        started = {s.name for s in stages}
        items = []
        for s in stages:
            text = Text(no_wrap=True)
            if s.failed:
                text.append(f"x {s.name}", style="bold red")
            elif s.ended is None:
                frame = _SPIN[int(now * 2) % len(_SPIN)]
                text.append(f"{frame} {s.name}", style="bold yellow")
            else:
                text.append(f"{_DONE} {s.name}", style="green")
            text.append(f" {clock((s.ended or now) - s.started)}", style="dim")
            if s.detail and s.ended is None:
                text.append(f" {s.detail}", style="dim")
            items.append(text)
        for name in expected_stages(self.k):
            if name not in started:
                items.append(Text(f"{_PENDING} {name}", style="dim", no_wrap=True))
        return Columns(items, padding=(0, 3))

    def _table(self) -> Table | None:
        names, rows, _ = loop_table_rows(self.cycles)
        if not rows:
            return None
        table = Table(box=None, pad_edge=False, header_style="bold", show_edge=False)
        for name in names:
            table.add_column(name, justify="left" if name == "month" else "right")
        shown = rows[-PANEL_ROWS:]
        if len(rows) > len(shown):
            table.caption = f"{len(rows) - len(shown)} earlier iterations above"
        for row in shown:
            table.add_row(*row)
        return table

    def _curves(self) -> Table | None:
        records = [c.loop for c in self.cycles if int(c.loop.get("k") or 0) >= 2]
        if not records:
            return None
        names, rows, _ = loop_table_rows(self.cycles)
        last = dict(zip(names, rows[-1], strict=True))
        table = Table(box=None, show_header=False, pad_edge=False)
        table.add_column(style="bold")
        table.add_column(style="cyan")
        table.add_column(justify="right")
        for series, path in HEADLINE_PATHS.items():
            label = CURVE_LABELS.get(series, series)
            table.add_row(label, sparkline([_dig(r, path) for r in records]), last.get(label, "-"))
        return table
