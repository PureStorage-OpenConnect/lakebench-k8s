"""The Training tab for a loop run.

``build_loop_training`` reads the serialized run record and returns, per
iteration, what the train stage and the model did: seconds and training
months, the fixed and per-month cost fitted over the iterations, throughput,
average precision against the promotion margin, the model in production, what
the model raised, and the label supply. Every figure names the record path it
came from and says whether it was recorded or derived; a value the record does
not hold is ``NR`` (not recorded), never a stand-in.

``render_loop_training`` draws the block as static SVG and HTML, styled with
the replay's own stylesheet. It has no script, so the same data gives the same
bytes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from html import escape
from typing import Any

from lakebench.reports.loop_replay import (
    _LOOP_CSS,
    _at,
    _cell,
    _num,
    _resolve,
    _round,
)
from lakebench.reports.replay import _CSS

LOOP_TRAINING_VERSION = 1

#: A challenger is promoted when its average precision beats production's by
#: this much (docs/benchmarks/aml/loop.md, "Train and promote"). The record
#: does not hold it.
PROMOTION_MARGIN = 0.01
_MARGIN_BASIS = "documented in Train and promote; not a recorded field"
_MIN_MONTH_COUNTS = 3
_DOCS = (
    "https://github.com/PureStorage-OpenConnect/lakebench-k8s/blob/main/docs/benchmarks/aml/loop.md"
)
_DOCS_TRAIN = _DOCS + "#train-and-promote"

_FIT_BASIS = "derived: least squares of train seconds on training months"
_E = escape


def _derived(
    value: float | None, path: str, how: str, sources: Sequence[str], digits: int = 3
) -> dict[str, Any]:
    return _cell(_round(value, digits), path, f"derived: {how}", sources=list(sources))


def _ratio(num: dict[str, Any], den: dict[str, Any], path: str, how: str) -> dict[str, Any]:
    n, d = _num(num["value"]), _num(den["value"])
    value = n / d if n is not None and d else None
    return _derived(value, path, how, [num["path"], den["path"]])


def _months(record: Mapping[str, Any], base: str) -> dict[str, Any]:
    path = f"{base}.train_months"
    value = _resolve(record, path)
    count = len(value) if isinstance(value, list) else None
    return _cell(count, path, "derived: length of the recorded list of months")


def _iteration(record: Mapping[str, Any], i: int, cycle: Mapping[str, Any]) -> dict[str, Any]:
    loop_path = f"cycles[{i}].loop"
    model = f"{loop_path}.business.model"
    train = f"{loop_path}.stages.train.seconds"
    seconds = _at(record, train)
    rows = _at(record, f"{model}.train_rows")
    units = _at(record, f"{model}.units")
    sample = _at(record, f"{model}.sample_fraction")
    fraction = _num(sample["value"])
    ml = f"{loop_path}.business.alerts.ML1_model"
    return {
        "index": i,
        "path": loop_path,
        "k": _at(record, f"{loop_path}.k"),
        "trained": _at(record, f"{model}.trained"),
        "train_seconds": seconds,
        "train_months": _months(record, model),
        "train_rows": rows,
        "units": units,
        "rows_per_second": _ratio(
            rows, seconds, f"{model}.train_rows / {train}", "train_rows over train seconds"
        ),
        "units_per_second": _ratio(
            units, seconds, f"{model}.units / {train}", "units over train seconds"
        ),
        "sample_fraction": sample,
        "capped": fraction is not None and fraction < 1,
        "ap_challenger": _at(record, f"{model}.ap_challenger"),
        "ap_production": _at(record, f"{model}.ap_production"),
        "promoted": _at(record, f"{model}.promoted"),
        "reason": _at(record, f"{model}.reason"),
        "eval_positives": _at(record, f"{model}.eval_positives"),
        "version_in_production": _at(record, f"{model}.version_in_production"),
        "ml1_alerts": _at(record, ml),
        "ml_only_escalations": _at(record, f"{loop_path}.business.ml_only_escalations"),
        "ml_detect_seconds": _at(record, f"{loop_path}.stages.ml-detect.seconds"),
        "positives": _at(record, f"{model}.positives"),
        "censored_units": _at(record, f"{model}.censored_units"),
    }


def _fit(iterations: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Seconds = a + b * months over the iterations that trained."""
    points = []
    for it in iterations:
        s, m = _num(it["train_seconds"]["value"]), _num(it["train_months"]["value"])
        if it["trained"]["value"] is True and s is not None and m is not None:
            points.append((m, s, it["train_seconds"]["path"], it["train_months"]["path"]))
    distinct = len({p[0] for p in points})
    out: dict[str, Any] = {
        "basis": _FIT_BASIS,
        "points": len(points),
        "distinct_month_counts": distinct,
        "sources": sorted({p[2] for p in points} | {p[3] for p in points}),
    }
    if distinct < _MIN_MONTH_COUNTS:
        out.update(
            fitted=False,
            reason=(
                f"not fitted: {distinct} distinct training-month count"
                f"{'' if distinct == 1 else 's'}, at least {_MIN_MONTH_COUNTS} needed"
            ),
        )
        return out
    n = len(points)
    mx = sum(p[0] for p in points) / n
    my = sum(p[1] for p in points) / n
    sxx = sum((p[0] - mx) ** 2 for p in points)
    b = sum((p[0] - mx) * (p[1] - my) for p in points) / sxx
    a = my - b * mx
    out.update(fitted=True, a=_round(a), b=_round(b), reason=None)
    return out


def build_loop_training(record: Mapping[str, Any]) -> dict[str, Any] | None:
    """The Training data block for a loop run, or None when *record* is not
    one or holds no iterations."""
    if (record.get("pipeline_benchmark") or {}).get("pipeline_mode") != "loop":
        return None
    cycles = [c for c in record.get("cycles") or [] if isinstance(c, Mapping)]
    if not cycles:
        return None
    iterations = [
        _iteration(record, i, c)
        for i, c in enumerate(record.get("cycles") or [])
        if isinstance(c, Mapping)
    ]
    fit = _fit(iterations)
    if fit["fitted"]:
        for it in iterations:
            m = _num(it["train_months"]["value"])
            it["fitted_seconds"] = _derived(
                fit["a"] + fit["b"] * m if m is not None else None,
                "fit.a + fit.b * train_months",
                "fitted cost at this iteration's training months",
                [it["train_months"]["path"]],
                2,
            )
    return {
        "version": LOOP_TRAINING_VERSION,
        "kind": "loop-training",
        "run_id": record.get("run_id"),
        "margin": {
            "value": PROMOTION_MARGIN,
            "path": "docs/benchmarks/aml/loop.md",
            "basis": _MARGIN_BASIS,
        },
        "fit": fit,
        "iterations": iterations,
    }


# -- drawing ----------------------------------------------------------------

_GREEN, _RED, _BLUE, _GREY = "#277353", "#a8463e", "#3d6fa3", "#7e8b80"
_W, _H, _L, _R, _T, _B = 640, 170, 58, 14, 10, 24

_CSS_TRAINING = """
#lb-training .tr-body{padding:10px 14px 12px}
#lb-training .tr-body svg{display:block;width:100%;height:auto;background:#f4f8f4;border-radius:4px}
#lb-training .tr-body svg text{font:10px ui-sans-serif,sans-serif;fill:#5f7367}
#lb-training table{width:100%;border-collapse:collapse;margin-top:8px;font-size:12px;font-variant-numeric:tabular-nums}
#lb-training th,#lb-training td{text-align:right;padding:3px 6px;border-bottom:1px solid #e4ebe5;white-space:nowrap}
#lb-training th:first-child,#lb-training td:first-child{text-align:left;position:sticky;left:0;background:#fff}
#lb-training .tr-scroll{overflow-x:auto}
#lb-training td[title]{cursor:help}
#lb-training .flag{color:#a8463e;font-weight:700}
#lb-training .note{padding:6px 14px 10px;font-size:12px;color:#5f7367}
#lb-training .legend{display:flex;gap:14px;font-size:11px;color:#5f7367;margin-top:6px;flex-wrap:wrap}
#lb-training .legend i{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:4px;vertical-align:-1px}
"""


def _title(cell: Mapping[str, Any]) -> str:
    sources = cell.get("sources")
    extra = f"; from {', '.join(sources)}" if sources else ""
    return f"{cell['path']} ({cell['basis']}){extra}"


def _num_text(value: Any, digits: int = 0) -> str:
    n = _num(value)
    return "NR" if n is None else f"{n:,.{digits}f}"


def _text(cell: Mapping[str, Any], digits: int = 0, suffix: str = "") -> str:
    v = cell["value"]
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, str):
        return v
    n = _num_text(v, digits)
    return n if n == "NR" else n + suffix


def _td(cell: Mapping[str, Any], digits: int = 0, suffix: str = "", extra: str = "") -> str:
    return (
        f'<td title="{_E(_title(cell), quote=True)}"{extra}>{_E(_text(cell, digits, suffix))}</td>'
    )


def _table(
    iterations: Sequence[Mapping[str, Any]],
    rows: Sequence[tuple[str, Any]],
) -> str:
    head = "".join(
        f'<th title="{_E(_title(it["k"]), quote=True)}">{_E(_text(it["k"]))}</th>'
        for it in iterations
    )
    body = "".join(
        f"<tr><td>{_E(label)}</td>{''.join(cells(it) for it in iterations)}</tr>"
        for label, cells in rows
    )
    return (
        f'<div class="tr-scroll"><table><thead><tr><th>k</th>{head}</tr></thead>'
        f"<tbody>{body}</tbody></table></div>"
    )


def _fmt_cell(key: str, digits: int = 0, suffix: str = ""):
    return lambda it: _td(it[key], digits, suffix)


def _scale(values: Sequence[float], zero: bool) -> tuple[float, float]:
    lo, hi = (0.0 if zero else min(values)), max(values)
    if hi <= lo:
        hi = lo + 1.0
    pad = 0 if zero else (hi - lo) * 0.1
    return (lo - pad if not zero else lo), hi + pad


def _chart(
    iterations: Sequence[Mapping[str, Any]],
    series: Sequence[tuple[str, str, Sequence[tuple[float, str] | None], str]],
    digits: int,
    zero: bool = True,
    bands: Sequence[tuple[float, float] | None] = (),
    markers: Sequence[int] = (),
    label: str = "",
) -> str:
    """A static line chart over iterations. A series is (name, color, points,
    style) with one (value, tooltip) or None per iteration; ``style`` is
    ``line`` or ``dash``."""
    n = len(iterations)
    values = [p[0] for s in series for p in s[2] if p is not None]
    values += [v for b in bands if b is not None for v in b]
    if not values:
        return (
            f'<svg viewBox="0 0 {_W} 40" role="img" aria-label="{_E(label, quote=True)}">'
            f'<text x="{_L}" y="24">NR: no value recorded</text></svg>'
        )
    lo, hi = _scale(values, zero)
    pw, ph = _W - _L - _R, _H - _T - _B

    def x(i: int) -> float:
        return _L + (i + 0.5) * pw / n

    def y(v: float) -> float:
        return _T + ph - (v - lo) / (hi - lo) * ph

    out = [f'<svg viewBox="0 0 {_W} {_H}" role="img" aria-label="{_E(label, quote=True)}">']
    for t in (lo, (lo + hi) / 2, hi):
        out.append(
            f'<line x1="{_L}" x2="{_W - _R}" y1="{y(t):.1f}" y2="{y(t):.1f}" stroke="#dbe6dd"/>'
            f'<text x="{_L - 6}" y="{y(t) + 3:.1f}" text-anchor="end">{t:,.{digits}f}</text>'
        )
    sw = pw / n
    for i, b in enumerate(bands):
        if b is None:
            continue
        out.append(
            f'<rect x="{x(i) - sw * 0.4:.1f}" y="{y(b[1]):.1f}" width="{sw * 0.8:.1f}" '
            f'height="{max(y(b[0]) - y(b[1]), 1.0):.1f}" fill="#c9dfd0" opacity=".8">'
            f"<title>{_E(_MARGIN_BASIS)}: production AP to production AP + {PROMOTION_MARGIN}. "
            "A challenger is promoted only when it is above the upper edge.</title></rect>"
        )
    for i, it in enumerate(iterations):
        out.append(
            f'<text x="{x(i):.1f}" y="{_H - 8}" text-anchor="middle">{_E(_text(it["k"]))}</text>'
        )
    for name, color, pts, style in series:
        run: list[str] = []
        runs: list[list[str]] = []
        for i, p in enumerate(pts):
            if p is None:
                if run:
                    runs.append(run)
                run = []
            else:
                run.append(f"{x(i):.1f},{y(p[0]):.1f}")
        if run:
            runs.append(run)
        dash = ' stroke-dasharray="4 3"' if style == "dash" else ""
        for r in runs:
            if len(r) > 1:
                out.append(
                    f'<polyline points="{" ".join(r)}" fill="none" stroke="{color}" '
                    f'stroke-width="1.6"{dash}/>'
                )
        if style == "dash":
            continue
        for i, p in enumerate(pts):
            if p is not None:
                out.append(
                    f'<circle cx="{x(i):.1f}" cy="{y(p[0]):.1f}" r="3" fill="{color}">'
                    f"<title>{_E(name)}, k {_E(_text(iterations[i]['k']))}: {_E(p[1])}</title></circle>"
                )
    for i in markers:
        out.append(
            f'<path d="M{x(i):.1f} {_T + 2} l5 8 h-10 z" fill="{_RED}">'
            f"<title>promoted at k {_E(_text(iterations[i]['k']))}: "
            f"{_E(str(iterations[i]['reason']['value']))} ({_E(iterations[i]['reason']['path'])})"
            "</title></path>"
        )
    out.append("</svg>")
    return "".join(out)


def _pts(
    iterations: Sequence[Mapping[str, Any]], key: str, digits: int = 0
) -> list[tuple[float, str] | None]:
    out: list[tuple[float, str] | None] = []
    for it in iterations:
        v = _num(it[key]["value"])
        out.append(None if v is None else (v, f"{v:,.{digits}f}; {_title(it[key])}"))
    return out


def _legend(items: Sequence[tuple[str, str]]) -> str:
    return (
        '<div class="legend">'
        + "".join(f'<span><i style="background:{c}"></i>{_E(n)}</span>' for n, c in items)
        + "</div>"
    )


def _section(title: str, hint: str, body: str) -> str:
    return (
        f'<div class="canvas"><div class="layer-head">{_E(title)}<small>{hint}</small></div>'
        f'<div class="tr-body">{body}</div></div>'
    )


def _fit_text(fit: Mapping[str, Any]) -> str:
    from_ = f"; from {', '.join(fit['sources'])}" if fit["sources"] else ""
    title = _E(f"{_FIT_BASIS}{from_}", quote=True)
    if not fit["fitted"]:
        return f'<div class="note" title="{title}">{_E(fit["reason"])} (derived).</div>'
    return (
        f'<div class="note" title="{title}">Derived fit over {fit["points"]} iterations: '
        f"seconds = a + b * months, a = {fit['a']:,.1f} s fixed, "
        f"b = {fit['b']:,.1f} s per training month.</div>"
    )


def render_loop_training(data: Mapping[str, Any]) -> str:
    """The Training tab's panel. The same data gives the same bytes."""
    its: list[Mapping[str, Any]] = list(data["iterations"])
    fit = data["fit"]
    run_id = data.get("run_id")

    cost_series = [("train seconds", _GREEN, _pts(its, "train_seconds", 1), "line")]
    if fit["fitted"]:
        cost_series.append(("fit", _GREY, _pts(its, "fitted_seconds", 1), "dash"))
    cost = _section(
        "Train seconds and training months",
        "loop.stages.train.seconds; months from business.model.train_months",
        _chart(its, cost_series, 0, label="Train seconds per iteration")
        + _legend(
            [("train seconds", _GREEN)] + ([("fitted (derived)", _GREY)] if fit["fitted"] else [])
        )
        + _table(
            its,
            [
                ("train seconds", _fmt_cell("train_seconds", 1)),
                ("training months", _fmt_cell("train_months")),
            ]
            + ([("fitted seconds", _fmt_cell("fitted_seconds", 1))] if fit["fitted"] else []),
        )
        + _fit_text(fit),
    )

    rate = _section(
        "Throughput",
        "derived from train rows, units and train seconds",
        _chart(
            its,
            [
                ("rows per second", _GREEN, _pts(its, "rows_per_second"), "line"),
                ("units per second", _BLUE, _pts(its, "units_per_second"), "line"),
            ],
            0,
            label="Training throughput per iteration",
        )
        + _legend([("train rows per second", _GREEN), ("units per second", _BLUE)])
        + _table(
            its,
            [
                ("rows / s", _fmt_cell("rows_per_second")),
                ("units / s", _fmt_cell("units_per_second")),
                ("sample fraction", _sample_cell),
            ],
        )
        + '<div class="note">A sample fraction below 1 means the training row cap bound: '
        "negatives were sampled down and rows per second is the sampled set.</div>",
    )

    promoted = [i for i, it in enumerate(its) if it["promoted"]["value"] is True]
    bands = [
        None
        if _num(it["ap_production"]["value"]) is None
        else (
            float(_num(it["ap_production"]["value"])),  # type: ignore[arg-type]
            float(_num(it["ap_production"]["value"])) + PROMOTION_MARGIN,  # type: ignore[arg-type]
        )
        for it in its
    ]
    quality = _section(
        "Model quality",
        f'average precision, <a href="{_DOCS_TRAIN}">Train and promote</a>',
        _chart(
            its,
            [
                ("challenger AP", _GREEN, _pts(its, "ap_challenger", 3), "line"),
                ("production AP", _BLUE, _pts(its, "ap_production", 3), "line"),
            ],
            3,
            zero=False,
            bands=bands,
            markers=promoted,
            label="Average precision per iteration",
        )
        + _legend(
            [
                ("challenger", _GREEN),
                ("production", _BLUE),
                (f"production + {PROMOTION_MARGIN} margin (documented)", "#c9dfd0"),
                ("promoted", _RED),
            ]
        )
        + _table(
            its,
            [
                ("challenger AP", _fmt_cell("ap_challenger", 3)),
                ("production AP", _fmt_cell("ap_production", 3)),
                ("promoted", _fmt_cell("promoted")),
                ("n (eval positives)", _fmt_cell("eval_positives")),
            ],
        )
        + '<div class="note">Decisions are simulated, so average precision describes the '
        f'simulation, not detection quality. See <a href="{_DOCS_TRAIN}">Train and promote</a>.'
        "</div>",
    )

    version = _section(
        "Model in production",
        "business.model.version_in_production",
        _table(
            its,
            [
                ("in production", _fmt_cell("version_in_production")),
                ("ml-detect scores with", _scores_with(its)),
            ],
        )
        + '<div class="note">ml-detect at k scores with the model from k-1, so a model '
        "promoted at k first scores at k+1.</div>",
    )

    output = _section(
        "Model output",
        "business.alerts.ML1_model, business.ml_only_escalations, stages.ml-detect.seconds",
        _chart(
            its,
            [
                ("ML1_model alerts", _GREEN, _pts(its, "ml1_alerts"), "line"),
                ("ML-only escalations", _RED, _pts(its, "ml_only_escalations"), "line"),
            ],
            0,
            label="Model output per iteration",
        )
        + _legend([("ML1_model alerts", _GREEN), ("ML-only escalations", _RED)])
        + _table(
            its,
            [
                ("ML1_model alerts", _fmt_cell("ml1_alerts")),
                ("ML-only escalations", _fmt_cell("ml_only_escalations")),
                ("ml-detect seconds", _fmt_cell("ml_detect_seconds", 1)),
            ],
        ),
    )

    labels = _section(
        "Label supply",
        "business.model.units, positives, censored_units",
        _chart(
            its,
            [
                ("units", _GREEN, _pts(its, "units"), "line"),
                ("positives", _RED, _pts(its, "positives"), "line"),
                ("censored units", _GREY, _pts(its, "censored_units"), "line"),
            ],
            0,
            label="Label supply per iteration",
        )
        + _legend([("units", _GREEN), ("positives", _RED), ("censored units", _GREY)])
        + _table(
            its,
            [
                ("units", _fmt_cell("units")),
                ("positives", _fmt_cell("positives")),
                ("censored units", _fmt_cell("censored_units")),
            ],
        ),
    )

    css = (_CSS + _LOOP_CSS).replace("#lb-replay", "#lb-training") + _CSS_TRAINING
    return (
        f"<style>{css}</style>"
        '<div id="lb-training" class="loop">'
        '<div class="headline"><div>'
        f'<div class="eyebrow">Run {_E(str(run_id)) if run_id else "NR"}</div>'
        "<h1>Training</h1></div>"
        f'<div class="headline-right"><div class="mini"><strong>{len(its)}</strong>'
        "<span>iterations</span></div></div></div>"
        + cost
        + rate
        + quality
        + version
        + output
        + labels
        + '<div class="note">Hover a figure for its record path and whether it is recorded '
        "or derived. NR: not recorded.</div></div>"
    )


def _sample_cell(it: Mapping[str, Any]) -> str:
    cell = it["sample_fraction"]
    if it["capped"]:
        return (
            f'<td class="flag" title="{_E(_title(cell), quote=True)}">'
            f"{_E(_text(cell, 3))} (cap bound)</td>"
        )
    return _td(cell, 3)


def _scores_with(its: Sequence[Mapping[str, Any]]):
    def cell(it: Mapping[str, Any]) -> str:
        i = it["index"]
        prev = next((p for p in its if p["index"] == i - 1), None)
        if prev is None:
            c = _cell(None, f"cycles[{i}].loop.business.model.version_in_production")
        else:
            src = prev["version_in_production"]
            c = _cell(
                src["value"],
                src["path"],
                "derived: version in production at k-1",
            )
        return _td(c)

    return cell


__all__ = ["build_loop_training", "render_loop_training"]
