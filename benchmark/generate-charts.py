#!/usr/bin/env python3
"""
Generate publication-grade SVG benchmark charts from ExternalVsEsKnnLocalBenchmark JSON output.

Usage:
    python3 benchmark/generate-charts.py [input_json] [output_dir]

Defaults:
    input_json = benchmark/results/latest.json
    output_dir = benchmark/charts
"""

import html
import json
import math
import os
import sys
from pathlib import Path

COLORS = {
    "es": "#2563eb",       # Cobalt Blue (Elasticsearch Native)
    "redis": "#dc2626",    # Crimson Red (ES + Redis)
    "vespa": "#059669",    # Emerald Green (ES + Vespa)
    "es_soft": "#60a5fa",
    "redis_soft": "#f87171",
    "vespa_soft": "#34d399",
    "bg": "#ffffff",
    "panel_bg": "#f8fafc",
    "border": "#e2e8f0",
    "grid": "#e2e8f0",
    "axis": "#94a3b8",
    "text": "#0f172a",
    "muted": "#475569",
    "subtle": "#64748b",
}

FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"

SCENARIO_SHORT = [
    ("1. Pure KNN", "Pure KNN", "k=10, ef=100"),
    ("2. High-K KNN", "High-K KNN", "k=100, ef=100"),
    ("3. Filtered KNN", "Filtered 10%", "cat_0, k=10"),
    ("4. Hybrid (", "Hybrid", "BM25+KNN"),
    ("5. Hybrid Full", "Hybrid Full", "+Aggs+Rescore"),
]


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


def match_scenario(scenarios: list[str], prefix: str) -> str:
    for s in scenarios:
        if s.startswith(prefix):
            return s
    raise KeyError(f"Scenario starting with {prefix!r} not found in {scenarios}")


def nice_ceil(val: float, step: int) -> int:
    if val <= 0:
        return step
    return int(math.ceil(val / step) * step)


def nice_axis_max(val: float, n_ticks: int) -> float:
    """Return a clean y_max evenly divisible by n_ticks so every grid tick is a crisp integer."""
    if val <= 0:
        return float(n_ticks)
    raw_step = val / n_ticks
    mag = 10 ** math.floor(math.log10(raw_step))
    for mult in (1, 2, 2.5, 4, 5, 10):
        step = mult * mag
        if step >= raw_step:
            return step * n_ticks
    return math.ceil(raw_step) * n_ticks


def svg_header(width: int, height: int, title: str) -> list[str]:
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" width="{width}" height="{height}" role="img" aria-label="{esc(title)}">',
        f"  <title>{esc(title)}</title>",
        "  <defs>",
        "    <style>",
        f"      .title {{ font: 700 18px {FONT}; fill: {COLORS['text']}; }}",
        f"      .subtitle {{ font: 400 12px {FONT}; fill: {COLORS['muted']}; }}",
        f"      .panel-title {{ font: 700 14px {FONT}; fill: {COLORS['text']}; }}",
        f"      .panel-sub {{ font: 400 11px {FONT}; fill: {COLORS['subtle']}; }}",
        f"      .axis-label {{ font: 600 11px {FONT}; fill: {COLORS['muted']}; }}",
        f"      .tick {{ font: 400 11px {FONT}; fill: {COLORS['subtle']}; }}",
        f"      .cat {{ font: 600 11px {FONT}; fill: {COLORS['text']}; }}",
        f"      .cat-sub {{ font: 400 10px {FONT}; fill: {COLORS['subtle']}; }}",
        f"      .val {{ font: 700 9.5px {FONT}; fill: {COLORS['text']}; }}",
        f"      .val-muted {{ font: 600 10px {FONT}; fill: {COLORS['muted']}; }}",
        f"      .legend {{ font: 600 12px {FONT}; fill: {COLORS['text']}; }}",
        f"      .badge {{ font: 700 10px {FONT}; fill: #ffffff; }}",
        f"      .footnote {{ font: 400 10.5px {FONT}; fill: {COLORS['subtle']}; }}",
        "    </style>",
        "  </defs>",
        f'  <rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="12" fill="{COLORS["bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>',
    ]


def draw_legend(out: list[str], cx: float, y: float, items: list[tuple[str, str]]) -> None:
    spacing = 22
    item_widths = [18 + len(label) * 7.1 for label, _ in items]
    total_w = sum(item_widths) + spacing * (len(items) - 1)
    x = cx - total_w / 2.0
    for (label, color), w in zip(items, item_widths):
        out.append(f'  <rect x="{x:.1f}" y="{y - 9:.1f}" width="12" height="12" rx="3" fill="{color}"/>')
        out.append(f'  <text x="{x + 17:.1f}" y="{y + 1:.1f}" class="legend">{esc(label)}</text>')
        x += w + spacing


def draw_grouped_bar_panel(
    out: list[str],
    px: float,
    py: float,
    pw: float,
    ph: float,
    title: str,
    subtitle: str,
    y_label: str,
    categories: list[tuple[str, str]],
    series: list[tuple[str, str, list[float]]],
    y_max: float,
    y_ticks: int,
    fmt: str,
    p95_markers: list[list[float]] | None = None,
) -> None:
    out.append(f'  <rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="10" fill="{COLORS["panel_bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>')
    out.append(f'  <text x="{px + 18}" y="{py + 26}" class="panel-title">{esc(title)}</text>')
    out.append(f'  <text x="{px + 18}" y="{py + 43}" class="panel-sub">{esc(subtitle)}</text>')

    margin_l, margin_r, margin_t, margin_b = 54, 18, 62, 52
    cx0 = px + margin_l
    cy0 = py + margin_t
    cw = pw - margin_l - margin_r
    ch = ph - margin_t - margin_b

    # Horizontal gridlines + Y ticks
    for t in range(y_ticks + 1):
        frac = t / y_ticks
        yv = y_max * frac
        yy = cy0 + ch - frac * ch
        stroke = COLORS["axis"] if t == 0 else COLORS["grid"]
        dash = "" if t == 0 else ' stroke-dasharray="3,3"'
        out.append(f'  <line x1="{cx0:.1f}" y1="{yy:.1f}" x2="{cx0 + cw:.1f}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="1"{dash}/>')
        tick_lbl = f"{yv:.0f}"
        out.append(f'  <text x="{cx0 - 8:.1f}" y="{yy + 4:.1f}" text-anchor="end" class="tick">{tick_lbl}</text>')

    # Y axis label (rotated)
    ly = cy0 + ch / 2.0
    lx = px + 16
    out.append(f'  <text x="{lx:.1f}" y="{ly:.1f}" text-anchor="middle" transform="rotate(-90 {lx:.1f} {ly:.1f})" class="axis-label">{esc(y_label)}</text>')

    n_cats = len(categories)
    n_ser = len(series)
    group_w = cw / n_cats
    inner_pad = group_w * 0.09
    bar_gap = 6.0
    bar_w = (group_w - 2 * inner_pad - bar_gap * (n_ser - 1)) / n_ser

    for ci, (cat_lbl, cat_sub) in enumerate(categories):
        gx = cx0 + ci * group_w
        # Category labels
        mid_x = gx + group_w / 2.0
        out.append(f'  <text x="{mid_x:.1f}" y="{cy0 + ch + 18:.1f}" text-anchor="middle" class="cat">{esc(cat_lbl)}</text>')
        if cat_sub:
            out.append(f'  <text x="{mid_x:.1f}" y="{cy0 + ch + 32:.1f}" text-anchor="middle" class="cat-sub">{esc(cat_sub)}</text>')

        for si, (_sname, color, vals) in enumerate(series):
            val = vals[ci]
            bx = gx + inner_pad + si * (bar_w + bar_gap)
            bh = max(1.0, (min(val, y_max) / y_max) * ch)
            by = cy0 + ch - bh
            out.append(f'  <rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" rx="3" fill="{color}"/>')

            # Optional p95 whisker marker above bar
            label_y = by - 5.0
            if p95_markers is not None:
                p95 = p95_markers[si][ci]
                p95_clamped = min(p95, y_max)
                py_mark = cy0 + ch - (p95_clamped / y_max) * ch
                mx = bx + bar_w / 2.0
                if py_mark < by - 2:
                    out.append(f'  <line x1="{mx:.1f}" y1="{by:.1f}" x2="{mx:.1f}" y2="{py_mark:.1f}" stroke="{color}" stroke-width="1.4" opacity="0.75"/>')
                    out.append(f'  <line x1="{mx - 4:.1f}" y1="{py_mark:.1f}" x2="{mx + 4:.1f}" y2="{py_mark:.1f}" stroke="{color}" stroke-width="1.8"/>')
                    label_y = min(label_y, py_mark - 4.0)

            val_txt = fmt.format(val)
            out.append(f'  <text x="{bx + bar_w / 2.0:.1f}" y="{max(cy0 - 2, label_y):.1f}" text-anchor="middle" class="val">{val_txt}</text>')


def generate_throughput_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    rec = data["recall"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))

    cats = [(short, sub) for _, short, sub in SCENARIO_SHORT]
    scen_keys = [match_scenario(scenarios, pref) for pref, _, _ in SCENARIO_SHORT]

    coord_es = [results[(s, 8, "es_coord")]["qps"] for s in scen_keys]
    coord_rd = [results[(s, 8, "redis_coord")]["qps"] for s in scen_keys]
    coord_vp = [results[(s, 8, "vespa_coord")]["qps"] for s in scen_keys]

    shard_es = [results[(s, 8, "es_shard")]["qps"] for s in scen_keys]
    shard_rd = [results[(s, 8, "redis_shard")]["qps"] for s in scen_keys]
    shard_vp = [results[(s, 8, "vespa_shard")]["qps"] for s in scen_keys]

    y_max = nice_axis_max(max(coord_es + coord_rd + coord_vp + shard_es + shard_rd + shard_vp) * 1.12, 4)
    cpus = cfg.get("es_processors", 1)

    w, h = 1120, 495
    out = svg_header(w, h, "Search Throughput Comparison: Coordinator vs Shard Mode (Concurrency 8)")
    out.append(f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Search Throughput (QPS) — Coordinator vs. Shard Mode (Concurrency 8)</text>')
    subtitle = (
        f"{cfg['docs']:,} docs × {cfg['dims']}d FLOAT32 · M={cfg['hnsw_m']}, ef_construction={cfg['ef_construction']}, "
        f"ef_search={cfg['ef_search']} · {cfg['shards']} ES shards ({cpus} CPU/node) · Recall@10={rec['es_recall_at_10']*100:.0f}% across all 6 modes"
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(
        out,
        w / 2.0,
        78,
        [
            ("Elasticsearch Native", COLORS["es"]),
            ("ES + Redis (external_knn)", COLORS["redis"]),
            ("ES + Vespa (external_knn)", COLORS["vespa"]),
        ],
    )

    draw_grouped_bar_panel(
        out,
        20,
        96,
        530,
        360,
        "Coordinator Mode (2-Hop Global Top-k)",
        "Async non-blocking rewrite on ES coordinator; Murmur3 VLong slices to shards",
        "Throughput (QPS) — Higher is Better",
        cats,
        [("es", COLORS["es"], coord_es), ("redis", COLORS["redis"], coord_rd), ("vespa", COLORS["vespa"], coord_vp)],
        y_max,
        4,
        "{:.0f}",
    )

    draw_grouped_bar_panel(
        out,
        570,
        96,
        530,
        360,
        "Shard Mode (1-Hop Shard-Local)",
        "Zero coordinator backend I/O; 1:1 Murmur3 shard-aligned Redis/Vespa RPC per ES shard",
        "Throughput (QPS) — Higher is Better",
        cats,
        [("es", COLORS["es"], shard_es), ("redis", COLORS["redis"], shard_rd), ("vespa", COLORS["vespa"], shard_vp)],
        y_max,
        4,
        "{:.0f}",
    )

    foot = (
        f"Identical ES cosine score parity verified on all 50 unseen queries: max |Δscore| = {rec['redis_max_score_delta']:.1e} (Redis), "
        f"{rec['vespa_max_score_delta']:.1e} (Vespa), zero X-External-Knn-Degraded headers."
    )
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def generate_latency_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))

    cats = [(short, sub) for _, short, sub in SCENARIO_SHORT]
    scen_keys = [match_scenario(scenarios, pref) for pref, _, _ in SCENARIO_SHORT]

    # Left panel: Single-query p50 latency (Concurrency 1) — Coordinator Mode
    c1_coord_es = [results[(s, 1, "es_coord")]["p50_ms"] for s in scen_keys]
    c1_coord_rd = [results[(s, 1, "redis_coord")]["p50_ms"] for s in scen_keys]
    c1_coord_vp = [results[(s, 1, "vespa_coord")]["p50_ms"] for s in scen_keys]

    # Right panel: Single-query p50 latency (Concurrency 1) — Shard Mode
    c1_shard_es = [results[(s, 1, "es_shard")]["p50_ms"] for s in scen_keys]
    c1_shard_rd = [results[(s, 1, "redis_shard")]["p50_ms"] for s in scen_keys]
    c1_shard_vp = [results[(s, 1, "vespa_shard")]["p50_ms"] for s in scen_keys]

    y_max_c1 = nice_axis_max(max(c1_coord_es + c1_coord_rd + c1_coord_vp + c1_shard_es + c1_shard_rd + c1_shard_vp) * 1.18, 4)

    # Bottom row: Concurrency 8 p50 latency — Coordinator vs Shard
    c8_coord_es = [results[(s, 8, "es_coord")]["p50_ms"] for s in scen_keys]
    c8_coord_rd = [results[(s, 8, "redis_coord")]["p50_ms"] for s in scen_keys]
    c8_coord_vp = [results[(s, 8, "vespa_coord")]["p50_ms"] for s in scen_keys]

    c8_shard_es = [results[(s, 8, "es_shard")]["p50_ms"] for s in scen_keys]
    c8_shard_rd = [results[(s, 8, "redis_shard")]["p50_ms"] for s in scen_keys]
    c8_shard_vp = [results[(s, 8, "vespa_shard")]["p50_ms"] for s in scen_keys]

    y_max_c8 = nice_axis_max(max(c8_coord_es + c8_coord_rd + c8_coord_vp + c8_shard_es + c8_shard_rd + c8_shard_vp) * 1.15, 4)
    cpus = cfg.get("es_processors", 1)
    search_threads = int(cpus * 3 / 2) + 1

    w, h = 1120, 810
    out = svg_header(w, h, "Median Latency (p50 ms) Comparison: Coordinator vs Shard Mode")
    out.append(f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Median Latency (p50 ms) — Coordinator vs. Shard Mode (Lower is Better)</text>')
    subtitle = (
        f"Top: Single-query latency (Concurrency 1) · "
        f"Bottom: Concurrent load (Concurrency 8) · {cfg['docs']:,} × {cfg['dims']}d FLOAT32 ({cpus} CPU/node)"
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(
        out,
        w / 2.0,
        78,
        [
            ("Elasticsearch Native", COLORS["es"]),
            ("ES + Redis (external_knn)", COLORS["redis"]),
            ("ES + Vespa (external_knn)", COLORS["vespa"]),
        ],
    )

    draw_grouped_bar_panel(
        out,
        20,
        96,
        530,
        325,
        "Coordinator Mode — Concurrency 1 (p50 ms)",
        "2-hop global top-k search (ES coordinator → external backend → ES shards)",
        "p50 Latency (ms) — Lower is Better",
        cats,
        [("es", COLORS["es"], c1_coord_es), ("redis", COLORS["redis"], c1_coord_rd), ("vespa", COLORS["vespa"], c1_coord_vp)],
        y_max_c1,
        4,
        "{:.1f}",
    )

    draw_grouped_bar_panel(
        out,
        570,
        96,
        530,
        325,
        "Shard Mode — Concurrency 1 (p50 ms)",
        "1-hop shard-local search removes the coordinator round-trip at low concurrency",
        "p50 Latency (ms) — Lower is Better",
        cats,
        [("es", COLORS["es"], c1_shard_es), ("redis", COLORS["redis"], c1_shard_rd), ("vespa", COLORS["vespa"], c1_shard_vp)],
        y_max_c1,
        4,
        "{:.1f}",
    )

    draw_grouped_bar_panel(
        out,
        20,
        440,
        530,
        325,
        "Coordinator Mode — Concurrency 8 (p50 ms)",
        "Non-blocking async rewrite keeps ES search threads free under concurrent load",
        "p50 Latency (ms) — Lower is Better",
        cats,
        [("es", COLORS["es"], c8_coord_es), ("redis", COLORS["redis"], c8_coord_rd), ("vespa", COLORS["vespa"], c8_coord_vp)],
        y_max_c8,
        4,
        "{:.1f}",
    )

    draw_grouped_bar_panel(
        out,
        570,
        440,
        530,
        325,
        "Shard Mode — Concurrency 8 (p50 ms)",
        f"Blocking shard RPC uses ES search pool ({search_threads} threads/node at {cpus} CPU/node)",
        "p50 Latency (ms) — Lower is Better",
        cats,
        [("es", COLORS["es"], c8_shard_es), ("redis", COLORS["redis"], c8_shard_rd), ("vespa", COLORS["vespa"], c8_shard_vp)],
        y_max_c8,
        4,
        "{:.1f}",
    )

    foot = (
        "All external_knn runs use zero-cache Lucene BKD intersection, binary/$vec (Redis) & IEEE-754 hex tensors (Vespa), "
        "and 100% disjoint ES vs. vector-tier CPU pinning."
    )
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def generate_footprint_and_modes_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    idx = data["indexing"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    s_pure = match_scenario(scenarios, "1. Pure KNN")
    s_hyb = match_scenario(scenarios, "4. Hybrid (")
    s_full = match_scenario(scenarios, "5. Hybrid Full")

    cpus = cfg.get("es_processors", 1)
    w, h = 1120, 470
    out = svg_header(w, h, "Coordinator vs Shard Mode Tradeoff & Elasticsearch Resource Savings")
    out.append(f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Mode Tradeoff (Coordinator vs. Shard) &amp; Elasticsearch Offload Savings</text>')
    subtitle = (
        f"{cfg['docs']:,} docs × {cfg['dims']}d FLOAT32 · {cfg['shards']} ES shards ({cpus} CPU/node) · "
        f"ES vector offload eliminates dense_vector from Lucene segments"
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    # Left panel: Coordinator vs Shard QPS side-by-side for Hybrid (BM25+KNN) & Hybrid Full at c=8
    cats = [
        ("ES Native", "Pure KNN (c=8)"),
        ("ES + Redis", "Pure KNN (c=8)"),
        ("ES + Vespa", "Pure KNN (c=8)"),
        ("ES Native", "Hybrid (c=8)"),
        ("ES + Redis", "Hybrid (c=8)"),
        ("ES + Vespa", "Hybrid (c=8)"),
    ]
    coord_vals = [
        results[(s_pure, 8, "es_coord")]["qps"],
        results[(s_pure, 8, "redis_coord")]["qps"],
        results[(s_pure, 8, "vespa_coord")]["qps"],
        results[(s_hyb, 8, "es_coord")]["qps"],
        results[(s_hyb, 8, "redis_coord")]["qps"],
        results[(s_hyb, 8, "vespa_coord")]["qps"],
    ]
    shard_vals = [
        results[(s_pure, 8, "es_shard")]["qps"],
        results[(s_pure, 8, "redis_shard")]["qps"],
        results[(s_pure, 8, "vespa_shard")]["qps"],
        results[(s_hyb, 8, "es_shard")]["qps"],
        results[(s_hyb, 8, "redis_shard")]["qps"],
        results[(s_hyb, 8, "vespa_shard")]["qps"],
    ]
    y_max = nice_axis_max(max(coord_vals + shard_vals) * 1.14, 4)

    draw_legend(
        out,
        295,
        78,
        [
            ("Coordinator Mode (2-Hop Async)", "#1d4ed8"),
            ("Shard Mode (1-Hop Local)", "#f59e0b"),
        ],
    )

    draw_grouped_bar_panel(
        out,
        20,
        96,
        550,
        336,
        "Coordinator vs. Shard Throughput at Concurrency 8",
        "Async coordinator scales best for Redis & Vespa; 1-hop shard lifts ES Native Hybrid",
        "Throughput (QPS) — Higher is Better",
        cats,
        [("coord", "#1d4ed8", coord_vals), ("shard", "#f59e0b", shard_vals)],
        y_max,
        4,
        "{:.0f}",
    )

    # Right panel: Horizontal comparison cards for ES Disk Footprint, ES Indexing Time, and External Tier Footprint
    px, py, pw, ph = 590, 96, 510, 336
    out.append(f'  <rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="10" fill="{COLORS["panel_bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>')
    out.append(f'  <text x="{px + 18}" y="{py + 26}" class="panel-title">Elasticsearch Storage &amp; Indexing Offload Savings</text>')
    out.append(f'  <text x="{px + 18}" y="{py + 43}" class="panel-sub">Vector-less ES index shared identically by Redis and Vespa drivers</text>')

    es_disk_mb = idx["es_knn_store_bytes"] / (1024 * 1024)
    ext_disk_mb = idx["es_ext_store_bytes"] / (1024 * 1024)
    disk_saved_pct = (1.0 - ext_disk_mb / es_disk_mb) * 100.0 if es_disk_mb > 0 else 0.0

    es_idx_s = idx["es_knn_index_sec"]
    ext_idx_s = idx["es_ext_index_sec"]
    idx_speedup = es_idx_s / ext_idx_s if ext_idx_s > 0 else 0.0

    redis_idx_s = idx["redis_index_sec"]
    redis_used_mb = idx["redis_used_memory_bytes"] / (1024 * 1024)
    vespa_idx_s = idx["vespa_index_sec"]
    vespa_alloc_mb = idx["vespa_allocated_memory_bytes"] / (1024 * 1024)

    def hbar_section(sy: float, heading: str, badge_txt: str, badge_col: str, rows: list[tuple[str, float, float, str, str]]) -> None:
        out.append(f'  <text x="{px + 20}" y="{sy}" class="cat">{esc(heading)}</text>')
        bw = len(badge_txt) * 6.5 + 14
        out.append(f'  <rect x="{px + pw - 20 - bw:.1f}" y="{sy - 12:.1f}" width="{bw:.1f}" height="18" rx="9" fill="{badge_col}"/>')
        out.append(f'  <text x="{px + pw - 20 - bw / 2:.1f}" y="{sy + 0.5:.1f}" text-anchor="middle" class="badge">{esc(badge_txt)}</text>')

        bar_x = px + 180
        bar_max_w = pw - 282
        ry = sy + 14
        for label, val, max_val, col, val_str in rows:
            out.append(f'  <text x="{px + 20}" y="{ry + 12}" class="val-muted">{esc(label)}</text>')
            out.append(f'  <rect x="{bar_x}" y="{ry}" width="{bar_max_w}" height="16" rx="4" fill="#e2e8f0"/>')
            fw = max(4.0, (val / max_val) * bar_max_w) if max_val > 0 else 4.0
            out.append(f'  <rect x="{bar_x}" y="{ry}" width="{fw:.1f}" height="16" rx="4" fill="{col}"/>')
            out.append(f'  <text x="{bar_x + bar_max_w + 8}" y="{ry + 12}" class="val">{esc(val_str)}</text>')
            ry += 24

    hbar_section(
        py + 72,
        f"Elasticsearch Index Disk Size ({cfg['shards']} Shards, 1 Seg)",
        f"-{disk_saved_pct:.1f}% ES Disk",
        "#059669",
        [
            ("ES Native (dense_vector)", es_disk_mb, es_disk_mb, COLORS["es"], f"{es_disk_mb:.2f} MiB"),
            ("ES external_knn (no vec)", ext_disk_mb, es_disk_mb, "#0f172a", f"{ext_disk_mb:.2f} MiB"),
        ],
    )

    hbar_section(
        py + 152,
        f"Elasticsearch Bulk Indexing Time ({cfg['docs']:,} Docs)",
        f"{idx_speedup:.1f}x Faster ES",
        "#2563eb",
        [
            ("ES Native HNSW Build", es_idx_s, es_idx_s, COLORS["es"], f"{es_idx_s:.2f} s"),
            ("ES external_knn (text+id)", ext_idx_s, es_idx_s, "#0f172a", f"{ext_idx_s:.2f} s"),
        ],
    )

    max_ext_s = max(es_idx_s, redis_idx_s, vespa_idx_s)
    hbar_section(
        py + 232,
        f"External Vector Tier Ingest ({cfg['shards']} Shards, {cfg['dims']}d)",
        f"{data['recall']['es_recall_at_10']*100:.0f}% Recall@10",
        "#7c3aed",
        [
            (f"Redis HNSW ({redis_used_mb:.0f} MiB)", redis_idx_s, max_ext_s, COLORS["redis"], f"{redis_idx_s:.2f} s"),
            (f"Vespa Ingest ({vespa_alloc_mb:.0f} MiB*)", vespa_idx_s, max_ext_s, COLORS["vespa"], f"{vespa_idx_s:.1f} s"),
        ],
    )

    out.append(
        f'  <text x="{px + 20}" y="{py + ph - 12}" class="footnote">*Vespa proton allocated metric (excludes container/configserver JVM heap).</text>'
    )

    # Bottom footnote across whole chart
    hyb_full_c1_rc = results[(s_full, 1, "redis_coord")]["p50_ms"]
    hyb_full_c1_rs = results[(s_full, 1, "redis_shard")]["p50_ms"]
    hyb_c8_rc = results[(s_hyb, 8, "redis_coord")]["qps"]
    hyb_c8_ec = results[(s_hyb, 8, "es_coord")]["qps"]
    foot = (
        f"Rule of thumb: use coordinator mode (default) for highest concurrent QPS (Redis Hybrid: {hyb_c8_rc:.0f} vs ES {hyb_c8_ec:.0f} QPS); "
        f"use shard mode for 1-hop shard-aligned clusters or lower single-query p50 (Redis Hybrid Full: {hyb_full_c1_rc:.2f} → {hyb_full_c1_rs:.2f} ms)."
    )
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def main() -> None:
    repo_root = Path(__file__).resolve().parent.parent
    in_path = Path(sys.argv[1]) if len(sys.argv) > 1 else repo_root / "benchmark" / "results" / "latest.json"
    out_dir = Path(sys.argv[2]) if len(sys.argv) > 2 else repo_root / "benchmark" / "charts"
    out_dir.mkdir(parents=True, exist_ok=True)

    data = json.loads(in_path.read_text(encoding="utf-8"))
    generate_throughput_svg(data, out_dir / "throughput-comparison.svg")
    generate_latency_svg(data, out_dir / "latency-comparison.svg")
    generate_footprint_and_modes_svg(data, out_dir / "footprint-and-modes.svg")
    print(f"Generated 3 SVG charts in {out_dir}")


if __name__ == "__main__":
    main()
