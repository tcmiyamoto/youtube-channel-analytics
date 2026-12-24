"""Render the README's findings charts from the dbt analyses (docs/images/*.png).

Each chart runs the same compiled query as its findings table (dbt/analyses/), so the
numbers in the charts and in the README can't drift apart.

    .venv/bin/python scripts/make_charts.py
"""

from __future__ import annotations

import subprocess

import matplotlib

matplotlib.use("Agg")  # files only, no window
import matplotlib.pyplot as plt  # noqa: E402
import psycopg2  # noqa: E402
from matplotlib.ticker import FuncFormatter, PercentFormatter  # noqa: E402

from youtube_pipeline.config import PROJECT_ROOT, load_settings  # noqa: E402

OUT = PROJECT_ROOT / "docs" / "images"
COMPILED = PROJECT_ROOT / "dbt" / "target" / "compiled" / "youtube_channels" / "analyses"

# Validated two-slot categorical palette (blue, orange) on a white surface, plus text inks.
BLUE, ORANGE = "#257de0", "#f47230"
INK, INK_2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
CONTEXT = "#b3b3b3"  # gray for bars that give context to the highlighted one
SMALL_TYPES = {"sports", "gaming", "how_to"}  # one channel each: anecdotes, left out of the charts

plt.rcParams.update({
    "font.family": ["Helvetica Neue", "Helvetica", "Arial", "DejaVu Sans"],
    "font.size": 11,
    "text.color": INK,
    "axes.labelcolor": INK_2,
    "axes.edgecolor": AXIS,
    "xtick.color": INK_2,
    "ytick.color": INK_2,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "figure.dpi": 100,
    "savefig.dpi": 200,
})


def query(name: str) -> list[dict]:
    """Run a compiled dbt analysis and return its rows as dicts."""
    subprocess.run([str(PROJECT_ROOT / "scripts" / "dbt"), "compile", "--select", name, "--quiet"],
                   check=True, stdout=subprocess.DEVNULL)
    sql = (COMPILED / f"{name}.sql").read_text(encoding="utf-8")
    conn = psycopg2.connect(**load_settings().warehouse_connect_kwargs())
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d.name for d in cur.description]
            return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]
    finally:
        conn.close()


def titled(fig, title: str, subtitle: str) -> None:
    fig.text(0.02, 0.97, title, fontsize=15, fontweight="bold", va="top")
    fig.text(0.02, 0.905, subtitle, fontsize=11, color=INK_2, va="top")


def legend(ax, labels_colors, *, loc="lower right") -> None:
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for _, c in labels_colors]
    ax.legend(handles, [label for label, _ in labels_colors], loc=loc, frameon=False, fontsize=10,
              labelcolor=INK_2, handlelength=1, handleheight=1)


def paired_bars(rows, *, key, a, b, a_label, b_label, title, subtitle, filename, xmax=None, sort_by=None) -> None:
    """Horizontal paired bars per channel type, each bar labelled with its value.

    Rows are ordered by sort_by (default: the second measure), largest at the top.
    """
    rows = [r for r in rows if r[key] not in SMALL_TYPES and r[key] != "ALL CHANNELS"]
    rows.sort(key=lambda r: float(r[sort_by or b]))  # barh draws bottom-up, so ascending = largest on top
    labels = [r[key].replace("_", " ") for r in rows]
    y = range(len(rows))
    h = 0.34  # bar thickness in row units: thin, leaving air in each row

    fig, ax = plt.subplots(figsize=(8.5, 0.62 * len(rows) + 1.9))
    fig.subplots_adjust(left=0.17, right=0.95, top=0.80, bottom=0.08)
    for offset, col, color in ((h / 2 + 0.02, a, BLUE), (-h / 2 - 0.02, b, ORANGE)):
        values = [float(r[col]) for r in rows]
        bars = ax.barh([i + offset for i in y], values, height=h, color=color)
        for bar, v in zip(bars, values, strict=True):
            ax.text(bar.get_width() + 0.6, bar.get_y() + h / 2, f"{v:.0f}%", va="center", fontsize=10, color=INK)
    ax.set_yticks(list(y), labels)
    ax.tick_params(axis="y", length=0, labelsize=11, labelcolor=INK)
    ax.xaxis.set_major_formatter(PercentFormatter(decimals=0))
    ax.set_xlim(0, xmax or max(max(float(r[a]), float(r[b])) for r in rows) * 1.12)
    ax.grid(axis="x", color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.spines["left"].set_visible(False)
    legend(ax, [(a_label, BLUE), (b_label, ORANGE)])
    titled(fig, title, subtitle)
    fig.savefig(OUT / filename, facecolor="white")
    plt.close(fig)


def chart_channel_types() -> None:
    """One bar per channel type: views per subscriber, the headline highlighted, average marked."""
    rows = query("q1_channel_types")
    average = next(float(r["views_per_subscriber"]) for r in rows if r["channel_type"] == "ALL CHANNELS")
    rows = [r for r in rows if r["channel_type"] not in SMALL_TYPES and r["channel_type"] != "ALL CHANNELS"]
    rows.sort(key=lambda r: float(r["views_per_subscriber"]))  # barh draws bottom-up: largest on top
    values = [float(r["views_per_subscriber"]) for r in rows]
    colors = [BLUE if r["channel_type"] == "kids" else CONTEXT for r in rows]

    fig, ax = plt.subplots(figsize=(8.5, 4.9))
    fig.subplots_adjust(left=0.17, right=0.95, top=0.80, bottom=0.10)
    bars = ax.barh(range(len(rows)), values, height=0.5, color=colors)
    for bar, v in zip(bars, values, strict=True):
        ax.text(bar.get_width() + 12, bar.get_y() + bar.get_height() / 2, f"{v:,.0f}",
                va="center", fontsize=10.5, color=INK)
    ax.axvline(average, color=INK_2, linewidth=1.5, linestyle=(0, (6, 4)), zorder=0)
    ax.text(average + 10, len(rows) - 0.45, f"All 50 channels: {average:,.0f}", fontsize=10, color=INK_2,
            va="bottom")
    ax.set_yticks(range(len(rows)), [r["channel_type"].replace("_", " ") for r in rows])
    ax.tick_params(axis="y", length=0, labelsize=11, labelcolor=INK)
    ax.tick_params(axis="x", length=0)
    ax.set_xlim(0, max(values) * 1.12)
    ax.set_ylim(-0.6, len(rows) - 0.1)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))
    ax.set_xlabel("Lifetime views per subscriber")
    ax.grid(axis="x", color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.spines["left"].set_visible(False)
    titled(fig, "Kids channels get the most views per subscriber",
           "Lifetime views ÷ subscribers. Creators have the most subscribers but sit below the average")
    fig.savefig(OUT / "q1_channel_types.png", facecolor="white")
    plt.close(fig)


def chart_shorts() -> None:
    paired_bars(
        query("q2_shorts_vs_long"), key="channel_type",
        a="pct_uploads_shorts", b="pct_views_from_shorts",
        a_label="Uploads that are Shorts", b_label="Views from Shorts",
        title="Shorts are a creator format",
        subtitle="Music labels post Shorts but get almost no views from them (YouTube's own Shorts labels)",
        filename="q2_shorts_by_type.png", xmax=100,
    )


def line_chart(series, x_labels, *, title, subtitle, ylabel, filename, y_fmt, label_at=None) -> None:
    """Two lines over ordered categories, named directly instead of with a legend.

    Each line is named at its end, unless label_at gives another point index for it
    (used where an end label would land on the other line).
    """
    label_at = label_at or {}
    fig, ax = plt.subplots(figsize=(8.5, 4.8))
    fig.subplots_adjust(left=0.11, right=0.83, top=0.80, bottom=0.12)
    for name, values, color in series:
        xs = [i for i, v in enumerate(values) if v is not None]
        ys = [v for v in values if v is not None]
        ax.plot(xs, ys, color=color, linewidth=2, solid_capstyle="round", solid_joinstyle="round")
        ax.scatter(xs, ys, s=40, color=color, edgecolors="white", linewidths=2, zorder=3)
        if name in label_at:
            i = label_at[name]
            ax.annotate(f"{name}: {y_fmt(values[i])}", (i, values[i]), xytext=(0, 12), textcoords="offset points",
                        ha="center", va="bottom", fontsize=10.5, color=INK)
        else:
            ax.annotate(f"{name}\n{y_fmt(ys[-1])}", (xs[-1], ys[-1]), xytext=(10, 0), textcoords="offset points",
                        va="center", fontsize=10.5, color=INK)
    ax.set_xticks(range(len(x_labels)), x_labels)
    ax.tick_params(axis="x", length=0)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: y_fmt(v)))
    ax.set_ylim(bottom=0)
    ax.set_ylabel(ylabel)
    ax.grid(axis="y", color=GRID, linewidth=1)
    ax.set_axisbelow(True)
    ax.spines["left"].set_visible(False)
    ax.tick_params(axis="y", length=0)
    titled(fig, title, subtitle)
    fig.savefig(OUT / filename, facecolor="white")
    plt.close(fig)


def compact(v: float) -> str:
    if v == 0:
        return "0"
    return f"{v / 1e6:.1f}M" if v >= 1e6 else f"{v / 1e3:.0f}K"


def chart_cadence() -> None:
    rows = query("q4_upload_cadence")
    by = {(r["format_group"], r["cadence_quartile"]): float(r["median_views_k"]) * 1e3 for r in rows}
    line_chart(
        [("Long-form", [by[("long_form", q)] for q in range(1, 5)], BLUE),
         ("Shorts", [by[("short", q)] for q in range(1, 5)], ORANGE)],
        ["Quietest\nquarter", "2nd", "3rd", "Busiest\nquarter"],
        title="Busier months, fewer views per video",
        subtitle="Median views per video in each channel's months, grouped by how much the channel posted that month",
        ylabel="Median views per video", filename="q4_upload_cadence.png", y_fmt=compact,
    )


def chart_lifecycle() -> None:
    rows = query("q5_video_lifecycle")
    buckets = sorted({r["age_bucket"] for r in rows})
    by = {(r["format_group"], r["age_bucket"]): float(r["median_views_k"]) * 1e3 for r in rows}
    # Shorts older than 5 years are only Shorts' first months: too unusual to plot as a trend.
    shorts = [by.get(("short", b)) if not b.startswith("7") else None for b in buckets]
    line_chart(
        [("Long-form", [by[("long_form", b)] for b in buckets], BLUE), ("Shorts", shorts, ORANGE)],
        [b.split(": ")[1].replace(" ", "\n", 1) for b in buckets],
        title="Shorts level off within months; long-form keeps growing",
        subtitle="Median lifetime views by video age (different videos at each age, not the same videos over time)",
        ylabel="Median lifetime views", filename="q5_video_lifecycle.png", y_fmt=compact,
        label_at={"Shorts": max(range(len(shorts)), key=lambda i: shorts[i] or 0)},  # name Shorts at its peak
    )


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for make in (chart_channel_types, chart_shorts, chart_cadence, chart_lifecycle):
        make()
        print("wrote", make.__name__)
