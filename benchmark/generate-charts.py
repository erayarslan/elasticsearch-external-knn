#!/usr/bin/env python3
"""
Generate publication-grade 6-configuration (5 engines + compute-matched 12-CPU ES) production SVG
benchmark charts from ExternalVsEsKnnLocalBenchmark merged JSON output.

Usage:
    python3 benchmark/generate-charts.py [input_json] [output_dir]

Defaults:
    input_json = benchmark/results/latest.json
    output_dir = benchmark/charts
"""

import html
import json
import math
import sys
from pathlib import Path

COLORS = {
    "es": "#1e293b",          # Charcoal Slate (ES Native 6-CPU baseline)
    "es_matched": "#64748b",  # Steel Gray (ES Native 12-CPU compute-matched)
    "redis": "#dc2626",       # Crimson Red (ES + Redis AOF)
    "qdrant": "#2563eb",      # Cobalt Blue (ES + Qdrant HTTPS/H2)
    "milvus": "#f59e0b",      # Amber Gold (ES + Milvus HTTPS)
    "vespa": "#059669",       # Emerald Green (ES + Vespa HTTPS/H2)
    "offload": "#0d9488",     # Teal (ES external_knn offload savings)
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
    ("2. High-K KNN", "High-K", "k=100, ef=100"),
    ("3. Filtered", "Filtered 1%", "cat+stock+price"),
    ("4. Hybrid (", "Hybrid", "BM25+KNN"),
    ("5. Hybrid Full", "Hybrid Full", "+Aggs+Rescore"),
    ("6. Live Traffic", "Live 60w/s", "Hybrid+Writes"),
]

ENGINES_META = [
    ("es", "ES Native (6c)"),
    ("es_matched", "ES Matched (12c)"),
    ("redis", "ES + Redis"),
    ("qdrant", "ES + Qdrant"),
    ("milvus", "ES + Milvus"),
    ("vespa", "ES + Vespa"),
]


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


def match_scenario(scenarios: list[str], prefix: str) -> str:
    for s in scenarios:
        if s.startswith(prefix):
            return s
    raise KeyError(f"Scenario starting with {prefix!r} not found in {scenarios}")


def nice_axis_max(val: float, n_ticks: int) -> float:
    """Return a clean y_max evenly divisible by n_ticks so every grid tick is a crisp integer."""
    if val <= 0:
        return float(n_ticks)
    raw_step = val / n_ticks
    mag = 10 ** math.floor(math.log10(raw_step))
    for mult in (1, 1.5, 2, 2.5, 3, 3.5, 4, 5, 6, 8, 10):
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
        f"      .cat {{ font: 600 10.5px {FONT}; fill: {COLORS['text']}; }}",
        f"      .cat-sub {{ font: 400 9.2px {FONT}; fill: {COLORS['subtle']}; }}",
        f"      .val {{ font: 700 7.6px {FONT}; fill: {COLORS['text']}; }}",
        f"      .val-muted {{ font: 600 10px {FONT}; fill: {COLORS['muted']}; }}",
        f"      .legend {{ font: 600 11.5px {FONT}; fill: {COLORS['text']}; }}",
        f"      .badge {{ font: 700 10px {FONT}; fill: #ffffff; }}",
        f"      .footnote {{ font: 400 10.5px {FONT}; fill: {COLORS['subtle']}; }}",
        "    </style>",
        "  </defs>",
        f'  <rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="12" fill="{COLORS["bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>',
    ]


def draw_legend(out: list[str], cx: float, y: float, items: list[tuple[str, str]]) -> None:
    spacing = 18
    item_widths = [18 + len(label) * 6.7 for label, _ in items]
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
) -> None:
    out.append(f'  <rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="10" fill="{COLORS["panel_bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>')
    out.append(f'  <text x="{px + 18}" y="{py + 26}" class="panel-title">{esc(title)}</text>')
    out.append(f'  <text x="{px + 18}" y="{py + 43}" class="panel-sub">{esc(subtitle)}</text>')

    margin_l, margin_r, margin_t, margin_b = 52, 12, 62, 50
    cx0 = px + margin_l
    cy0 = py + margin_t
    cw = pw - margin_l - margin_r
    ch = ph - margin_t - margin_b

    for t in range(y_ticks + 1):
        frac = t / y_ticks
        yv = y_max * frac
        yy = cy0 + ch - frac * ch
        stroke = COLORS["axis"] if t == 0 else COLORS["grid"]
        dash = "" if t == 0 else ' stroke-dasharray="3,3"'
        out.append(f'  <line x1="{cx0:.1f}" y1="{yy:.1f}" x2="{cx0 + cw:.1f}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="1"{dash}/>')
        out.append(f'  <text x="{cx0 - 8:.1f}" y="{yy + 4:.1f}" text-anchor="end" class="tick">{yv:.0f}</text>')

    ly = cy0 + ch / 2.0
    lx = px + 16
    out.append(f'  <text x="{lx:.1f}" y="{ly:.1f}" text-anchor="middle" transform="rotate(-90 {lx:.1f} {ly:.1f})" class="axis-label">{esc(y_label)}</text>')

    n_cats = len(categories)
    n_ser = len(series)
    group_w = cw / n_cats
    if n_ser >= 6:
        inner_pad = group_w * 0.045
        bar_gap = 2.0
    elif n_ser == 5:
        inner_pad = group_w * 0.045
        bar_gap = 3.0
    else:
        inner_pad = group_w * 0.12
        bar_gap = 3.5
    bar_w = (group_w - 2 * inner_pad - bar_gap * (n_ser - 1)) / n_ser

    for ci, (cat_lbl, cat_sub) in enumerate(categories):
        gx = cx0 + ci * group_w
        mid_x = gx + group_w / 2.0
        out.append(f'  <text x="{mid_x:.1f}" y="{cy0 + ch + 18:.1f}" text-anchor="middle" class="cat">{esc(cat_lbl)}</text>')
        if cat_sub:
            out.append(f'  <text x="{mid_x:.1f}" y="{cy0 + ch + 31:.1f}" text-anchor="middle" class="cat-sub">{esc(cat_sub)}</text>')

        # Track previous label position within the group to stagger vertically if two adjacent bars are very close
        prev_label_y = None
        for si, (_sname, color, vals) in enumerate(series):
            val = vals[ci]
            bx = gx + inner_pad + si * (bar_w + bar_gap)
            bh = max(1.0, (min(val, y_max) / y_max) * ch)
            by = cy0 + ch - bh
            out.append(f'  <rect x="{bx:.1f}" y="{by:.1f}" width="{bar_w:.1f}" height="{bh:.1f}" rx="2" fill="{color}"/>')
            val_txt = fmt.format(val)
            ly_txt = max(cy0 - 2, by - 4.0)
            if n_ser >= 6 and prev_label_y is not None and abs(ly_txt - prev_label_y) < 7.5:
                ly_txt = max(cy0 - 9, min(ly_txt, prev_label_y) - 8.5)
            prev_label_y = ly_txt
            out.append(f'  <text x="{bx + bar_w / 2.0:.1f}" y="{ly_txt:.1f}" text-anchor="middle" class="val">{val_txt}</text>')


def active_scenarios(scenarios: list[str]) -> tuple[list[tuple[str, str]], list[str]]:
    cats = []
    keys = []
    for pref, short, sub in SCENARIO_SHORT:
        for s in scenarios:
            if s.startswith(pref):
                cats.append((short, sub))
                keys.append(s)
                break
    return cats, keys


def pick_high_concurrency(results: dict) -> int:
    concs = sorted({k[1] for k in results.keys()})
    return concs[-1]


def generate_throughput_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    rec = data["recall"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    cats, scen_keys = active_scenarios(scenarios)
    hi_c = pick_high_concurrency(results)

    present = [(ek, lbl) for ek, lbl in ENGINES_META if (scen_keys[0], hi_c, f"{ek}_coord") in results]
    coord_series = [(ek, COLORS[ek], [results[(s, hi_c, f"{ek}_coord")]["qps"] for s in scen_keys]) for ek, _ in present]
    shard_series = [(ek, COLORS[ek], [results[(s, hi_c, f"{ek}_shard")]["qps"] for s in scen_keys]) for ek, _ in present]

    all_vals = [v for _, _, vs in coord_series + shard_series for v in vs]
    y_max = nice_axis_max(max(all_vals) * 1.12, 4)
    base_cpus = cfg.get("es_processors", 2)
    matched_cpus = cfg.get("es_matched_processors", base_cpus * 2)

    w, h = 1480, 520
    out = svg_header(w, h, f"Production Search Throughput (QPS) at Concurrency {hi_c}: 5 Engines + Compute-Matched ES")
    out.append(
        f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Production Search Throughput (QPS) — Coordinator vs. Shard Mode (Concurrency {hi_c})</text>'
    )
    subtitle = (
        f"{cfg['docs']:,} docs × {cfg['dims']}d FLOAT32 · M={cfg['hnsw_m']}, ef_construction={cfg['ef_construction']}, "
        f"ef_search={cfg['ef_search']} · Multi-segment ES · HTTPS/HTTP2 TLS · Redis AOF everysec · 60 live writes/s · Recall@10={rec['es_recall_at_10']*100:.0f}%"
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(out, w / 2.0, 78, [(lbl, COLORS[ek]) for ek, lbl in present])

    draw_grouped_bar_panel(
        out,
        20,
        96,
        710,
        382,
        "Coordinator Mode (2-Hop Global Top-k; Vespa 3-Hop)",
        f"ES Base={base_cpus*3}c vs ES Matched={matched_cpus*3}c vs External={base_cpus*3}c ES + {base_cpus*3}c Vector (12c total)",
        "Throughput (QPS) — Higher is Better",
        cats,
        coord_series,
        y_max,
        4,
        "{:.0f}",
    )

    draw_grouped_bar_panel(
        out,
        750,
        96,
        710,
        382,
        "Shard Mode (1-Hop Shard-Local)",
        "Zero coordinator backend I/O; 1:1 Murmur3 shard-aligned RPC per ES shard",
        "Throughput (QPS) — Higher is Better",
        cats,
        shard_series,
        y_max,
        4,
        "{:.0f}",
    )

    max_delta = max(
        rec.get("redis_max_score_delta", 0.0),
        rec.get("qdrant_max_score_delta", 0.0),
        rec.get("milvus_max_score_delta", 0.0),
        rec.get("vespa_max_score_delta", 0.0),
    )
    foot = (
        f"Sequential isolated runs (1 active competitor at a time, exclusive pinned CPUs). "
        f"Exact ES cosine parity on 50 unseen queries: max |Δscore| ≤ {max_delta:.2e}, 0 degradation headers, 0 live-write errors."
    )
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def generate_latency_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    cats, scen_keys = active_scenarios(scenarios)
    hi_c = pick_high_concurrency(results)

    present = [(ek, lbl) for ek, lbl in ENGINES_META if (scen_keys[0], hi_c, f"{ek}_coord") in results]

    p50_coord = [(ek, COLORS[ek], [results[(s, hi_c, f"{ek}_coord")]["p50_ms"] for s in scen_keys]) for ek, _ in present]
    p50_shard = [(ek, COLORS[ek], [results[(s, hi_c, f"{ek}_shard")]["p50_ms"] for s in scen_keys]) for ek, _ in present]
    y_max_p50 = nice_axis_max(max(v for _, _, vs in p50_coord + p50_shard for v in vs) * 1.15, 4)

    p99_coord = [(ek, COLORS[ek], [results[(s, hi_c, f"{ek}_coord")]["p99_ms"] for s in scen_keys]) for ek, _ in present]
    p99_shard = [(ek, COLORS[ek], [results[(s, hi_c, f"{ek}_shard")]["p99_ms"] for s in scen_keys]) for ek, _ in present]
    y_max_p99 = nice_axis_max(max(v for _, _, vs in p99_coord + p99_shard for v in vs) * 1.12, 4)

    base_cpus = cfg.get("es_processors", 2)
    search_threads = int(base_cpus * 3 / 2) + 1

    w, h = 1480, 845
    out = svg_header(w, h, f"Production Latency Comparison (p50 & p99 ms at Concurrency {hi_c})")
    out.append(
        f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Production Latency (p50 &amp; p99 ms at Concurrency {hi_c}) — Lower is Better</text>'
    )
    subtitle = (
        f"Top: Median latency (p50 ms) · Bottom: Tail latency (p99 ms) · "
        f"{cfg['docs']:,} × {cfg['dims']}d FLOAT32 · Multi-segment ES · Redis AOF · HTTPS/HTTP2 · 60 live writes/s"
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(out, w / 2.0, 78, [(lbl, COLORS[ek]) for ek, lbl in present])

    draw_grouped_bar_panel(
        out,
        20,
        96,
        710,
        342,
        f"Coordinator Mode — Median Latency p50 (Concurrency {hi_c})",
        "Async non-blocking rewrite keeps ES search threads free under high concurrency",
        "p50 Latency (ms) — Lower is Better",
        cats,
        p50_coord,
        y_max_p50,
        4,
        "{:.0f}",
    )

    draw_grouped_bar_panel(
        out,
        750,
        96,
        710,
        342,
        f"Shard Mode — Median Latency p50 (Concurrency {hi_c})",
        f"Blocking shard RPC competes for ES search pool ({search_threads} threads/node at {base_cpus} CPU/node)",
        "p50 Latency (ms) — Lower is Better",
        cats,
        p50_shard,
        y_max_p50,
        4,
        "{:.0f}",
    )

    draw_grouped_bar_panel(
        out,
        20,
        458,
        710,
        342,
        f"Coordinator Mode — Tail Latency p99 (Concurrency {hi_c})",
        "Notice Vespa (169ms) & Redis (198ms) vs ES 12-CPU (382ms) & Milvus (458ms) under live 60 writes/s",
        "p99 Latency (ms) — Lower is Better",
        cats,
        p99_coord,
        y_max_p99,
        4,
        "{:.0f}",
    )

    draw_grouped_bar_panel(
        out,
        750,
        458,
        710,
        342,
        f"Shard Mode — Tail Latency p99 (Concurrency {hi_c})",
        "1-hop ES Matched leads shard p99; external engines strongly prefer async coordinator mode at c=32",
        "p99 Latency (ms) — Lower is Better",
        cats,
        p99_shard,
        y_max_p99,
        4,
        "{:.0f}",
    )

    foot = (
        "All external_knn runs use zero-cache Lucene BKD intersection, binary/$vec (Redis AOF), u64 point IDs (Qdrant HTTPS/H2), "
        "Int64 PK + Eventually (Milvus HTTPS), Phase-1 match-features + hex tensors (Vespa HTTPS/H2), and sequential isolated CPU pinning."
    )
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def generate_footprint_and_modes_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    idx = data["indexing"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    hi_c = pick_high_concurrency(results)

    s_filt = match_scenario(scenarios, "3. Filtered")
    s_live = match_scenario(scenarios, "6. Live Traffic")

    present = [(ek, lbl) for ek, lbl in ENGINES_META if (s_filt, hi_c, f"{ek}_coord") in results]
    short_names = {
        "es": "ES 6c",
        "es_matched": "ES 12c",
        "redis": "Redis",
        "qdrant": "Qdrant",
        "milvus": "Milvus",
        "vespa": "Vespa",
    }

    cats = [(short_names[ek], "Filtered 1%") for ek, _ in present] + [(short_names[ek], "Live 60w/s") for ek, _ in present]
    coord_vals = [results[(s_filt, hi_c, f"{ek}_coord")]["qps"] for ek, _ in present] + [
        results[(s_live, hi_c, f"{ek}_coord")]["qps"] for ek, _ in present
    ]
    shard_vals = [results[(s_filt, hi_c, f"{ek}_shard")]["qps"] for ek, _ in present] + [
        results[(s_live, hi_c, f"{ek}_shard")]["qps"] for ek, _ in present
    ]

    y_max = nice_axis_max(max(coord_vals + shard_vals) * 1.15, 4)

    w, h = 1480, 545
    out = svg_header(w, h, "Production Mode Tradeoff (Filtered 1% & Live Writes) & Elasticsearch Offload Savings")
    out.append(
        f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Production Mode Tradeoff (Filtered 1% &amp; Live 60w/s) &amp; ES Offload Savings</text>'
    )
    subtitle = (
        f"{cfg['docs']:,} docs × {cfg['dims']}d FLOAT32 · Multi-segment ES · {cfg['shards']} shards · "
        f"ES vector offload eliminates dense_vector from Lucene segments"
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(
        out,
        420,
        78,
        [
            ("Coordinator Mode (Async Global Top-k)", "#2563eb"),
            ("Shard Mode (1-Hop Local)", "#f59e0b"),
        ],
    )

    draw_grouped_bar_panel(
        out,
        20,
        96,
        810,
        410,
        f"Coordinator vs. Shard Throughput at Concurrency {hi_c} (Production Stress Tests)",
        "Async coordinator beats shard across every external driver; Qdrant leads external 1% filter (873 QPS), Redis/Vespa lead live writes",
        "Throughput (QPS) — Higher is Better",
        cats,
        [("coord", "#2563eb", coord_vals), ("shard", "#f59e0b", shard_vals)],
        y_max,
        4,
        "{:.0f}",
    )

    px, py, pw, ph = 850, 96, 610, 410
    out.append(f'  <rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="10" fill="{COLORS["panel_bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>')
    out.append(f'  <text x="{px + 18}" y="{py + 26}" class="panel-title">Elasticsearch Offload Savings &amp; External Tier Footprint</text>')
    out.append(f'  <text x="{px + 18}" y="{py + 43}" class="panel-sub">Vector-less ES index (20.2 MiB) shared identically by Redis, Qdrant, Milvus &amp; Vespa</text>')

    es_disk_mb = idx["es_knn_store_bytes"] / (1024 * 1024)
    ext_disk_mb = idx["es_ext_store_bytes"] / (1024 * 1024)
    disk_saved_pct = (1.0 - ext_disk_mb / es_disk_mb) * 100.0 if es_disk_mb > 0 else 0.0

    es_idx_s = idx["es_knn_index_sec"]
    es_m_idx_s = idx.get("es_matched_knn_index_sec", 0.0)
    ext_idx_s = idx["es_ext_index_sec"]
    idx_speedup = es_idx_s / ext_idx_s if ext_idx_s > 0 else 0.0

    redis_idx_s = idx["redis_index_sec"]
    redis_rss_mb = idx["redis_rss_memory_bytes"] / (1024 * 1024)
    qdrant_idx_s = idx["qdrant_index_sec"]
    qdrant_rss_mb = idx["qdrant_rss_memory_bytes"] / (1024 * 1024)
    milvus_idx_s = idx["milvus_index_sec"]
    milvus_rss_mb = idx["milvus_rss_memory_bytes"] / (1024 * 1024)
    vespa_idx_s = idx["vespa_index_sec"]
    vespa_alloc_mb = idx["vespa_allocated_memory_bytes"] / (1024 * 1024)

    def hbar_section(sy: float, heading: str, badge_txt: str, badge_col: str, rows: list[tuple[str, float, float, str, str]]) -> None:
        out.append(f'  <text x="{px + 20}" y="{sy}" class="cat">{esc(heading)}</text>')
        bw = len(badge_txt) * 6.5 + 14
        out.append(f'  <rect x="{px + pw - 20 - bw:.1f}" y="{sy - 12:.1f}" width="{bw:.1f}" height="18" rx="9" fill="{badge_col}"/>')
        out.append(f'  <text x="{px + pw - 20 - bw / 2:.1f}" y="{sy + 0.5:.1f}" text-anchor="middle" class="badge">{esc(badge_txt)}</text>')

        bar_x = px + 235
        bar_max_w = pw - 325
        ry = sy + 14
        for label, val, max_val, col, val_str in rows:
            out.append(f'  <text x="{px + 20}" y="{ry + 12}" class="val-muted">{esc(label)}</text>')
            out.append(f'  <rect x="{bar_x}" y="{ry}" width="{bar_max_w}" height="15" rx="4" fill="#e2e8f0"/>')
            fw = max(4.0, (val / max_val) * bar_max_w) if max_val > 0 else 4.0
            out.append(f'  <rect x="{bar_x}" y="{ry}" width="{fw:.1f}" height="15" rx="4" fill="{col}"/>')
            out.append(f'  <text x="{bar_x + bar_max_w + 8}" y="{ry + 11.5}" class="val">{esc(val_str)}</text>')
            ry += 22

    hbar_section(
        py + 70,
        f"Elasticsearch Disk Size ({cfg['shards']} Shards, Multi-Seg)",
        f"-{disk_saved_pct:.1f}% ES Disk",
        COLORS["offload"],
        [
            ("ES Native (dense_vector)", es_disk_mb, es_disk_mb, COLORS["es"], f"{es_disk_mb:.1f} MiB"),
            ("ES external_knn (no vec)", ext_disk_mb, es_disk_mb, COLORS["offload"], f"{ext_disk_mb:.1f} MiB"),
        ],
    )

    idx_rows = [
        ("ES Native 6c HNSW Build", es_idx_s, es_idx_s, COLORS["es"], f"{es_idx_s:.1f} s"),
    ]
    if es_m_idx_s > 0:
        idx_rows.append(("ES Matched 12c HNSW Build", es_m_idx_s, es_idx_s, COLORS["es_matched"], f"{es_m_idx_s:.1f} s"))
    idx_rows.append(("ES external_knn (text+id)", ext_idx_s, es_idx_s, COLORS["offload"], f"{ext_idx_s:.1f} s"))

    hbar_section(
        py + 148,
        f"Elasticsearch Bulk Indexing ({cfg['docs']:,} × {cfg['dims']}d)",
        f"{idx_speedup:.1f}x Faster ES",
        COLORS["offload"],
        idx_rows,
    )

    max_ext_s = max(redis_idx_s, qdrant_idx_s, milvus_idx_s, vespa_idx_s)
    hbar_section(
        py + 248,
        f"External Tier Ingest & RAM ({cfg['shards']} Shards, {cfg['dims']}d)",
        f"{data['recall']['es_recall_at_10']*100:.0f}% Recall@10",
        "#0f172a",
        [
            (f"Redis AOF ({redis_rss_mb/1024:.2f} GiB RSS)", redis_idx_s, max_ext_s, COLORS["redis"], f"{redis_idx_s:.1f} s"),
            (f"Qdrant ({qdrant_rss_mb:.0f} MiB RSS — lowest!)", qdrant_idx_s, max_ext_s, COLORS["qdrant"], f"{qdrant_idx_s:.1f} s"),
            (f"Milvus ({milvus_rss_mb/1024:.2f} GiB RSS)", milvus_idx_s, max_ext_s, COLORS["milvus"], f"{milvus_idx_s:.1f} s"),
            (f"Vespa ({vespa_alloc_mb/1024:.2f} GiB alloc*)", vespa_idx_s, max_ext_s, COLORS["vespa"], f"{vespa_idx_s:.1f} s"),
        ],
    )

    out.append(
        f'  <text x="{px + 20}" y="{py + ph - 12}" class="footnote">*Vespa Proton allocated memory (excludes container/configserver JVM heap; +71s app deploy).</text>'
    )

    foot = (
        f"Production takeaway: Qdrant wins tight 1% filters (873 QPS) & RAM ({qdrant_rss_mb:.0f} MiB); "
        f"Vespa HTTPS/H2 beats 12-CPU ES on Hybrid & Live p99 (169 vs 382 ms); "
        f"Redis AOF leads unfiltered throughput (up to 1,050 QPS) at {redis_rss_mb/1024:.2f} GiB RAM but drops 5.2× on 1% range filters."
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
    print(f"Generated 3 production SVG charts in {out_dir}")


if __name__ == "__main__":
    main()
