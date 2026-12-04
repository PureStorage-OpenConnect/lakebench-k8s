"""Driver-log capture seam logic: the pure helpers that keep a long run's
driver log continuous across a severed ``kubectl logs -f``.

``kubectl logs -f`` is cut at the kubelet streamingConnectionIdleTimeout (4h
on the test cluster). Before 1.7.11 nothing restarted it, so a 24h record held
only the first ~4h of batches and the ingest ratio read a kept-up bronze as a
fraction of itself. These cover the two pure functions the resume path leans
on: ``_last_stamp`` (where to resume from) and ``merge_logs`` (how the kept and
live logs are spliced without a gap or a duplicate run).

No kubectl, no Spark: fast pure-Python.
"""

from __future__ import annotations

import random
import tracemalloc

import pytest

from lakebench.cli import _driver_log_capture as capture
from lakebench.cli._driver_log_capture import (
    DriverLogCapturer,
    finish_stage_capture,
    merge_logs,
    start_stage_capture,
)
from lakebench.metrics.collector import MetricsCollector


class TestLastStamp:
    def test_reads_the_last_timestamped_line(self, tmp_path):
        p = tmp_path / "d.log"
        p.write_text(
            "2026-10-21T14:27:18.258Z [lb] Batch 0: writing 4,014,036 rows\n"
            "2026-10-21T18:26:03.499Z [lb] Batch 621: writing 9,064,351 rows\n"
        )
        assert DriverLogCapturer._last_stamp(p) == "2026-10-21T18:26:03.499Z"

    def test_skips_trailing_unstamped_lines(self, tmp_path):
        # A kubectl error ('error: unexpected EOF') lands after the last real
        # line with no timestamp; resume must use the last STAMPED line.
        p = tmp_path / "d.log"
        p.write_text("2026-10-21T18:26:03.499Z [lb] Batch 621\nerror: unexpected EOF\n")
        assert DriverLogCapturer._last_stamp(p) == "2026-10-21T18:26:03.499Z"

    def test_none_when_no_stamp_is_available(self, tmp_path):
        # No stamped line (only a kubectl error), and a missing file, both
        # return None.
        p = tmp_path / "d.log"
        p.write_text("error: the server doesn't have a resource type\n")
        assert DriverLogCapturer._last_stamp(p) is None, "no stamped line"
        assert DriverLogCapturer._last_stamp(tmp_path / "nope.log") is None, "file missing"


class TestMergeLogs:
    def test_overlap_of_full_tail_is_not_duplicated(self):
        # live repeats the last _OVERLAP_LINES (3) kept lines (the --since-time
        # seam) then adds new ones; the shared run must appear once.
        kept = "a\nb\nc\nd\n"
        live = "b\nc\nd\ne\nf\n"
        assert merge_logs(kept, live) == "a\nb\nc\nd\ne\nf\n"

    def test_short_overlap_may_repeat_but_never_gaps(self):
        # --since-time has 1s granularity, so the seam overlap can be shorter
        # than the 3-line dedup window. The contract is "a few repeated lines
        # are fine, a gap is not": the new lines (d, e) must all be present,
        # even if b/c repeat. Downstream keys on distinct batch numbers.
        merged = merge_logs("a\nb\nc\n", "b\nc\nd\ne\n")
        assert merged is not None
        assert merged.endswith("d\ne\n")
        assert "d" in merged and "e" in merged

    def test_disjoint_logs_are_concatenated(self):
        assert merge_logs("a\nb\n", "c\nd\n") == "a\nb\nc\nd\n"

    def test_live_fully_contained_keeps_kept(self):
        # A resume that fetched only lines already captured adds nothing.
        assert merge_logs("a\nb\nc\n", "b\nc\n") == "a\nb\nc\n"

    def test_one_empty_side_returns_the_other(self):
        # Empty or None on either side returns the non-empty side unchanged.
        assert merge_logs(None, "a\nb\n") == "a\nb\n", "kept None"
        assert merge_logs("", "a\nb\n") == "a\nb\n", "kept empty"
        assert merge_logs("a\nb\n", None) == "a\nb\n", "live None"
        assert merge_logs("a\nb\n", "") == "a\nb\n", "live empty"


_RULE_LINES = (
    "[detection] W5_sanctions_match: alerts=83956 elapsed=238.7s\n"
    "[detection] W2_structuring: alerts=140771 elapsed=22.6s\n"
    "[detection] W7_cross_border_high_risk: alerts=25529667 elapsed=25.4s\n"
    "[detection] W8_dormant_reactivation: alerts=2922445 elapsed=44.7s\n"
)


class _FakeCapturer:
    def __init__(self, kept):
        self._kept = kept
        self.drained = None
        self.closed = False

    def drain(self, app, timeout):
        self.drained = (app, timeout)

    def text(self, app):
        return self._kept

    def close(self):
        self.closed = True


class TestStageCapture:
    def test_rule_lines_the_pod_log_lost_are_kept(self):
        # Kubelet rotation trims the front of a large driver log, so the pod
        # log read after the stage ends starts after the first rules' lines.
        # The capture kept since the pod started has them.
        spark = "".join(f"INFO Executor task {i}\n" for i in range(50))
        kept = _RULE_LINES.split("\n", 2)[0] + "\n" + _RULE_LINES.split("\n", 2)[1] + "\n" + spark
        live = spark + _RULE_LINES.split("\n", 2)[2]
        collector = MetricsCollector()
        lost = collector.parse_driver_logs(live, "gold-finalize")
        assert "W5_sanctions_match" not in lost.alerts_by_rule, "the trimmed log alone"
        capturer = _FakeCapturer(kept)
        whole = finish_stage_capture(capturer, "lakebench-gold-finalize", live)
        found = collector.parse_driver_logs(whole, "gold-finalize")
        assert found.alerts_by_rule == {
            "W5_sanctions_match": 83956,
            "W2_structuring": 140771,
            "W7_cross_border_high_risk": 25529667,
            "W8_dormant_reactivation": 2922445,
        }
        assert capturer.closed

    def test_drains_the_tail_before_reading_it(self):
        capturer = _FakeCapturer("a\n")
        finish_stage_capture(capturer, "lakebench-gold-finalize", "a\n")
        assert capturer.drained[0] == "lakebench-gold-finalize"

    def test_without_a_capture_the_pod_log_is_returned(self):
        assert finish_stage_capture(None, "lakebench-gold-finalize", "a\nb\n") == "a\nb\n"
        assert finish_stage_capture(None, "lakebench-gold-finalize", None) is None

    def test_an_unreadable_capture_still_returns_the_pod_log(self):
        class Broken(_FakeCapturer):
            def text(self, app):
                raise OSError("gone")

        capturer = Broken("")
        assert finish_stage_capture(capturer, "lakebench-gold-finalize", "a\n") == "a\n"
        assert capturer.closed

    def test_a_capture_that_cannot_start_is_none(self, monkeypatch, tmp_path):
        def refuse(self, apps):
            raise RuntimeError("no kubectl")

        monkeypatch.setattr(capture.DriverLogCapturer, "watch", refuse)
        assert start_stage_capture("ns", tmp_path, "lakebench-gold-finalize") is None

    @pytest.mark.parametrize("kept", [None, ""])
    def test_empty_capture_returns_the_pod_log(self, kept):
        assert finish_stage_capture(_FakeCapturer(kept), "app", "a\n") == "a\n"


_T = "2026-11-01T21:51:04.123456789Z "


def _capturer(tmp_path, data: bytes | None, app: str = "app") -> DriverLogCapturer:
    """A capturer whose newest capture of *app* is a file holding *data*
    (no file at all when None)."""
    cap = DriverLogCapturer("ns", tmp_path)
    path = tmp_path / f"{app}.driver.log"
    if data is not None:
        path.write_bytes(data)
    elif path.exists():
        path.unlink()
    cap._captures[app] = [("uid", None, path)]  # type: ignore[list-item]
    return cap


def _only_harness(log: str | None) -> str | None:
    if log is None:
        return None
    return "".join(line + "\n" for line in log.splitlines() if "[lb] " in line)


class TestHarnessText:
    def test_keeps_harness_lines_without_their_stamps(self, tmp_path):
        cap = _capturer(
            tmp_path,
            (
                f"{_T}INFO TaskSetManager: Finished task 1.0\n"
                f"{_T}[lb] Batch 0: writing 10 rows\n"
                f"{_T}INFO TaskSetManager: Finished task 2.0\n"
                "error: unexpected EOF\n"
                f"{_T}[lb] Batch 1: writing 20 rows\n"
            ).encode(),
        )
        assert cap.harness_text("app") == (
            "[lb] Batch 0: writing 10 rows\n[lb] Batch 1: writing 20 rows\n"
        )

    def test_undecodable_bytes_are_replaced_as_text_does(self, tmp_path):
        data = (
            f"{_T}[lb] Batch 0: name=".encode()
            + b"\xff\xfe"
            + b" rows=1\r\n"
            + f"{_T}INFO a\r{_T}[lb] Batch 1\n".encode()
            + _T.encode()
        )
        cap = _capturer(tmp_path, data)
        assert cap.harness_text("app") == _only_harness(cap.text("app"))
        assert cap.harness_text("app") == "[lb] Batch 0: name=�� rows=1\n[lb] Batch 1\n"

    def test_missing_capture_is_none_and_empty_file_is_empty(self, tmp_path):
        assert DriverLogCapturer("ns", tmp_path).harness_text("app") is None, "no capture"
        assert _capturer(tmp_path, None).harness_text("app") is None, "file missing"
        assert _capturer(tmp_path, b"").harness_text("app") == "", "empty file"

    def test_memory_follows_the_harness_lines_not_the_file(self, tmp_path, monkeypatch):
        # A ~20 MB log whose harness lines are a few KB: reading it whole (or
        # line by line into a list) peaks well above 8 MB. The seam window
        # is held to 1 MiB here; it is sized by the live log, not the file.
        monkeypatch.setattr(capture, "_WINDOW_SLACK_BYTES", 1024 * 1024)
        noise = f"{_T}INFO TaskSetManager: Finished task 0.0 in stage 1.0 (TID 1) in 5 ms\n"
        block = noise * 2000 + f"{_T}[lb] Batch N: writing 5 rows\n"
        reps = 20 * 1024 * 1024 // len(block) + 1
        cap = _capturer(tmp_path, b"")
        with open(tmp_path / "app.driver.log", "w") as fh:
            for _ in range(reps):
                fh.write(block)
        live = "INFO TaskSetManager: Finished task\n[lb] Batch N+1: writing 5 rows\n"
        tracemalloc.start()
        try:
            out = cap.harness_text("app")
            merged = cap.merged_harness_text("app", live)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert out == "[lb] Batch N: writing 5 rows\n" * reps
        assert merged == out + "[lb] Batch N+1: writing 5 rows\n"
        assert peak < 8 * 1024 * 1024, f"peak {peak:,} bytes for a log of {reps * len(block):,}"


# Line vocabulary for the seam cases: harness lines, Spark lines that repeat
# (so a three-line tail can occur more than once) and an empty line.
_VOCAB = [
    "[lb] Batch 1: writing 5 rows",
    "[lb] Batch 2: writing 7 rows",
    "[lb] gold refresh cycle 3",
    "INFO TaskSetManager: Finished task 0.0",
    "INFO TaskSetManager: Starting task 1.0",
    "INFO BlockManager: removed broadcast",
    "",
]


def _kept_bytes(lines: list[str]) -> bytes:
    """A capture file of *lines*, stamped as ``kubectl logs --timestamps``
    writes them; a kubectl error line has no stamp."""
    return "".join(
        (line if line.startswith("error:") else _T + line) + "\n" for line in lines
    ).encode()


class TestMergedHarnessText:
    """``merged_harness_text`` equals the harness lines of ``merge_logs``
    over the whole kept text, in every case ``merge_logs`` handles."""

    @staticmethod
    def _check(tmp_path, data: bytes | None, live: str | None) -> str | None:
        cap = _capturer(tmp_path, data)
        expected = _only_harness(merge_logs(cap.text("app"), live))
        got = cap.merged_harness_text("app", live)
        assert got == expected, (data, live)
        return got

    def test_overlap_continues_after_the_shared_lines(self, tmp_path):
        kept = ["[lb] Batch 1: a", "INFO x", "[lb] Batch 2: b", "INFO y", "INFO z"]
        live = "INFO x\n[lb] Batch 2: b\nINFO y\nINFO z\n[lb] Batch 3: c\nINFO w\n"
        got = self._check(tmp_path, _kept_bytes(kept), live)
        assert got == "[lb] Batch 1: a\n[lb] Batch 2: b\n[lb] Batch 3: c\n"

    def test_seam_is_found_on_whole_lines_not_harness_lines(self, tmp_path):
        # The last three harness lines of the kept log are not adjacent in the
        # live log, so merging the harness lines alone finds no overlap and
        # repeats them; the seam on whole lines does not.
        kept = ["[lb] B1", "INFO 1", "[lb] B2", "INFO 2", "[lb] B3", "INFO 3"]
        live = "INFO 1\n[lb] B2\nINFO 2\n[lb] B3\nINFO 3\n[lb] B4\n"
        got = self._check(tmp_path, _kept_bytes(kept), live)
        assert got == "[lb] B1\n[lb] B2\n[lb] B3\n[lb] B4\n"
        assert merge_logs(_only_harness("\n".join(kept)), _only_harness(live)) != got

    def test_live_wholly_inside_a_kept_log_that_grew(self, tmp_path):
        # The streams run on while the logs are read: the kept copy holds
        # lines written after the live log was taken.
        kept = ["[lb] B1", "INFO 1", "[lb] B2", "INFO 2", "[lb] B3", "INFO 3", "INFO 4"]
        live = "INFO 1\n[lb] B2\nINFO 2\n"
        got = self._check(tmp_path, _kept_bytes(kept), live)
        assert got == "[lb] B1\n[lb] B2\n[lb] B3\n"

    def test_no_shared_lines_appends_the_live_log(self, tmp_path):
        got = self._check(tmp_path, _kept_bytes(["[lb] B1", "INFO 1"]), "INFO 9\n[lb] B9\n")
        assert got == "[lb] B1\n[lb] B9\n"

    @pytest.mark.parametrize("live", [None, "", "INFO 1\n[lb] B9\n"])
    @pytest.mark.parametrize("data", [None, b"", _T.encode(), _kept_bytes(["[lb] B1", "INFO 1"])])
    def test_either_side_empty_or_missing(self, tmp_path, data, live):
        self._check(tmp_path, data, live)

    def test_no_capture_returns_the_live_harness_lines(self, tmp_path):
        cap = DriverLogCapturer("ns", tmp_path)
        assert cap.merged_harness_text("app", "INFO 1\n[lb] B9\n") == "[lb] B9\n"
        assert cap.merged_harness_text("app", None) is None

    def test_live_found_inside_the_window_after_older_lines_left_it(self, tmp_path, monkeypatch):
        # The window holds only the kept log's end; live inside that end is
        # still found.
        monkeypatch.setattr(capture, "_WINDOW_SLACK_BYTES", 0)
        kept = [f"[lb] B{i}" if i % 3 == 0 else f"INFO {i}" for i in range(2000)] + ["INFO z"]
        live = "INFO 1997\n[lb] B1998\nINFO 1999\n"
        got = self._check(tmp_path, _kept_bytes(kept), live)
        assert got is not None and got.endswith("[lb] B1998\n")

    def test_live_older_than_the_window_is_appended_again(self, tmp_path, monkeypatch):
        # The documented limit: a live log that ends before the window starts
        # is not found inside the kept log, and its harness lines repeat.
        monkeypatch.setattr(capture, "_WINDOW_SLACK_BYTES", 0)
        kept = [f"[lb] B{i}" if i % 3 == 0 else f"INFO {i}" for i in range(2000)]
        cap = _capturer(tmp_path, _kept_bytes(kept))
        live = "INFO 1\n[lb] B3\nINFO 4\n"
        assert cap.merged_harness_text("app", live) == _only_harness(cap.text("app")) + "[lb] B3\n"

    def test_lines_written_during_the_read_do_not_move_the_window(self, tmp_path, monkeypatch):
        # A running driver adds to the kept copy while it is read. Read to
        # the moving end, those lines push the live log out of the window and
        # its harness lines repeat; the read stops at the size at open.
        monkeypatch.setattr(capture, "_WINDOW_SLACK_BYTES", 0)
        kept = [f"[lb] B{i}" if i % 3 == 0 else f"INFO {i}" for i in range(2000)] + ["INFO z"]
        cap = _capturer(tmp_path, _kept_bytes(kept))
        path = tmp_path / "app.driver.log"
        expected = _only_harness(cap.text("app"))
        added = _kept_bytes([f"INFO late {i}" for i in range(2000)] + ["[lb] late"])

        class _Growing:
            def __init__(self, fh):
                self._fh = fh

            def __enter__(self):
                return self

            def __exit__(self, *exc):
                self._fh.close()

            def fileno(self):
                return self._fh.fileno()

            def __iter__(self):
                for n, raw in enumerate(self._fh):
                    if n == 0:
                        with open(path, "ab") as out:
                            out.write(added)
                    yield raw

        monkeypatch.setattr(capture, "open", lambda p, mode: _Growing(open(p, mode)), raising=False)
        got = cap.merged_harness_text("app", "INFO 1997\n[lb] B1998\nINFO 1999\n")
        assert got == expected
        assert got.count("[lb] B1998\n") == 1

    def test_random_logs_match_merge_logs(self, tmp_path):
        rng = random.Random(20261101)
        for _ in range(400):
            kept = [rng.choice(_VOCAB) for _ in range(rng.randint(0, 12))]
            if rng.random() < 0.2:
                kept.insert(rng.randint(0, len(kept)), "error: unexpected EOF")
            shape = rng.randrange(3)
            if shape == 0 and kept:  # live continues the kept log
                start = rng.randint(0, len(kept))
                live_lines = kept[start:] + [rng.choice(_VOCAB) for _ in range(rng.randint(0, 5))]
            elif shape == 1 and kept:  # live is a slice of the kept log
                a = rng.randint(0, len(kept))
                live_lines = kept[a : rng.randint(a, len(kept))]
            else:
                live_lines = [rng.choice(_VOCAB) for _ in range(rng.randint(0, 6))]
            live: str | None = "\n".join(live_lines) + rng.choice(["\n", ""])
            if not live_lines:
                live = rng.choice([None, ""])
            data = _kept_bytes(kept)
            if kept and rng.random() < 0.2:
                data = data[: rng.randint(0, len(data))]  # a tail cut mid-line
            self._check(tmp_path, data, live)


class TestLastStampReadsTheTail:
    def test_stamp_beyond_the_first_tail_window(self, tmp_path):
        # Three chunks of unstamped lines after the last stamped one: the
        # backwards read has to step back past them.
        p = tmp_path / "d.log"
        tail = "error: unexpected EOF " + "x" * 100 + "\n"
        reps = 3 * capture._TAIL_CHUNK_BYTES // len(tail) + 1
        p.write_text(
            "2026-10-21T14:27:18.258Z [lb] Batch 0\n"
            "2026-10-21T18:26:03.499Z [lb] Batch 621\n" + tail * reps
        )
        assert DriverLogCapturer._last_stamp(p) == "2026-10-21T18:26:03.499Z"

    def test_stamp_on_a_line_longer_than_the_tail_window(self, tmp_path):
        p = tmp_path / "d.log"
        long_line = "2026-10-21T18:26:03.499Z " + "y" * (2 * capture._TAIL_CHUNK_BYTES)
        p.write_text("2026-10-21T14:27:18.258Z a\n" + long_line + "\nerror: EOF\n")
        assert DriverLogCapturer._last_stamp(p) == "2026-10-21T18:26:03.499Z"

    def test_a_stamp_inside_a_line_is_not_a_stamped_line(self, tmp_path):
        # A read that starts inside a line, just before a stamp-like part of
        # it, must not take that part for the start of a line.
        p = tmp_path / "d.log"
        stamp_like = "2026-10-21T18:26:03.499Z "
        # The last read starts exactly at the stamp-like part.
        end = stamp_like + "e" * (capture._TAIL_CHUNK_BYTES - len(stamp_like) - 1) + "\n"
        p.write_text("2026-10-21T14:27:18.258Z first\nno stamp " + "z" * 1000 + end)
        assert DriverLogCapturer._last_stamp(p) == "2026-10-21T14:27:18.258Z"

    def test_reads_only_the_end_of_a_large_file(self, tmp_path):
        p = tmp_path / "d.log"
        line = "2026-10-21T14:27:18.258Z INFO TaskSetManager: Finished task 0.0 in stage 1.0\n"
        with open(p, "w") as fh:
            for _ in range(40 * 1024 * 1024 // len(line) + 1):
                fh.write(line)
            fh.write("2026-10-21T18:26:03.499Z [lb] last\nerror: unexpected EOF\n")
        tracemalloc.start()
        try:
            stamp = DriverLogCapturer._last_stamp(p)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert stamp == "2026-10-21T18:26:03.499Z"
        assert peak < 1024 * 1024, f"peak {peak:,} bytes"
