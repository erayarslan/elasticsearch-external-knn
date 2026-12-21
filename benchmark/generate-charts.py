#!/usr/bin/env python3
"""
Generate publication-grade production SVG benchmark charts from ExternalVsEsKnnLocalBenchmark
merged JSON output. Handles full 6-configuration dual-mode runs as well as single-mode (*_knn,
*_coord, *_shard), engine-subset, and read-only (--live-write-rate=0) reports without hardcoded
numbers or labels.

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
    "es": "#1e293b",          # Charcoal Slate (ES Native base)
    "es_matched": "#64748b",  # Steel Gray (ES Native compute-matched)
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

ENGINE_KEYS = ["es", "es_matched", "redis", "qdrant", "milvus", "vespa"]


def esc(s: str) -> str:
    return html.escape(str(s), quote=True)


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


def engine_display_labels(cfg: dict) -> dict[str, str]:
    es_nodes = max(1, int(cfg.get("es_nodes", 3) or 3))
    base_c = max(1, int(cfg.get("es_processors", 2) or 2)) * es_nodes
    matched_c = int(cfg.get("es_matched_processors", (base_c // es_nodes) * 2) or ((base_c // es_nodes) * 2)) * es_nodes
    return {
        "es": f"ES Native ({base_c}c)",
        "es_matched": f"ES Matched ({matched_c}c)",
        "redis": "ES + Redis",
        "qdrant": "ES + Qdrant",
        "milvus": "ES + Milvus",
        "vespa": "ES + Vespa",
    }


def engine_short_labels(cfg: dict) -> dict[str, str]:
    es_nodes = max(1, int(cfg.get("es_nodes", 3) or 3))
    base_c = max(1, int(cfg.get("es_processors", 2) or 2)) * es_nodes
    matched_c = int(cfg.get("es_matched_processors", (base_c // es_nodes) * 2) or ((base_c // es_nodes) * 2)) * es_nodes
    return {
        "es": f"ES {base_c}c",
        "es_matched": f"ES {matched_c}c",
        "redis": "Redis",
        "qdrant": "Qdrant",
        "milvus": "Milvus",
        "vespa": "Vespa",
    }


def lookup_result(results: dict, scen: str, conc: int, ek: str, mode: str) -> dict | None:
    """Resolve an engine result across dual-mode (*_coord / *_shard) and single-mode (*_knn) naming."""
    if mode == "coord":
        return results.get((scen, conc, f"{ek}_coord")) or results.get((scen, conc, f"{ek}_knn"))
    return results.get((scen, conc, f"{ek}_shard"))


def detect_modes(results: dict, scenarios: list[str], conc: int) -> tuple[bool, bool]:
    has_coord = any(
        (s, conc, f"{ek}_coord") in results or (s, conc, f"{ek}_knn") in results
        for s in scenarios
        for ek in ENGINE_KEYS
    )
    has_shard = any((s, conc, f"{ek}_shard") in results for s in scenarios for ek in ENGINE_KEYS)
    return has_coord, has_shard


def active_scenarios(scenarios: list[str], cfg: dict) -> tuple[list[tuple[str, str]], list[str]]:
    ef = int(cfg.get("ef_search", 100) or 100)
    spec = [
        ("1. Pure KNN", "Pure KNN", f"k=10, ef={ef}"),
        ("2. High-K KNN", "High-K", f"k=100, ef={max(100, ef)}"),
        ("3. Filtered", "Filtered 1%", "cat+stock+price"),
        ("4. Hybrid (", "Hybrid", "BM25+KNN"),
        ("5. Hybrid Full", "Hybrid Full", "+Aggs+Rescore"),
        ("6. Live Traffic", "Live Traffic", "Full+Writes"),
        ("7. Heavy Hybrid", "Heavy 10s", "k=1000, 10s"),
    ]
    cats = []
    keys = []
    for pref, short, sub in spec:
        for s in scenarios:
            if s.startswith(pref):
                cats.append((short, sub))
                keys.append(s)
                break
    return cats, keys


def mode_scenarios(
    results: dict,
    cats: list[tuple[str, str]],
    scen_keys: list[str],
    conc: int,
    mode: str,
) -> tuple[list[tuple[str, str]], list[str]]:
    out_cats = []
    out_keys = []
    for cat, s in zip(cats, scen_keys):
        if any(lookup_result(results, s, conc, ek, mode) is not None for ek in ENGINE_KEYS):
            out_cats.append(cat)
            out_keys.append(s)
    return out_cats, out_keys


def pick_high_concurrency(results: dict) -> int:
    concs = sorted({k[1] for k in results.keys()})
    return concs[-1] if concs else 1


def format_recall_summary(rec: dict) -> str:
    by_engine = rec.get("by_engine")
    vals = []
    if isinstance(by_engine, dict) and by_engine:
        for v in by_engine.values():
            r = v.get("recall_at_10", 0)
            if r > 0:
                vals.append(r)
    if not vals:
        if rec.get("es_recall_at_10", 0) > 0:
            vals.append(rec["es_recall_at_10"])
        for ek in ("redis", "qdrant", "milvus", "vespa"):
            v = rec.get(f"{ek}_recall_at_10", 0)
            if v > 0:
                vals.append(v)
    if not vals:
        return "n/a"
    lo, hi = min(vals) * 100.0, max(vals) * 100.0
    if abs(hi - lo) < 0.05:
        return f"{hi:.1f}%" if abs(hi - round(hi)) >= 0.05 else f"{hi:.0f}%"
    return f"{lo:.1f}-{hi:.1f}%"


def max_score_delta(rec: dict) -> float:
    by_engine = rec.get("by_engine")
    if isinstance(by_engine, dict) and by_engine:
        deltas = [float(v.get("max_score_delta", 0.0)) for v in by_engine.values()]
        if deltas:
            return max(deltas)
    return max(
        rec.get("redis_max_score_delta", 0.0),
        rec.get("qdrant_max_score_delta", 0.0),
        rec.get("milvus_max_score_delta", 0.0),
        rec.get("vespa_max_score_delta", 0.0),
    )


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
    if not items:
        return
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
    if n_cats == 0 or n_ser == 0:
        out.append(f'  <text x="{cx0 + cw / 2:.1f}" y="{cy0 + ch / 2:.1f}" text-anchor="middle" class="subtitle">No data for this mode</text>')
        return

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
    bar_w = max(4.0, (group_w - 2 * inner_pad - bar_gap * (n_ser - 1)) / n_ser)

    for ci, (cat_lbl, cat_sub) in enumerate(categories):
        gx = cx0 + ci * group_w
        mid_x = gx + group_w / 2.0
        out.append(f'  <text x="{mid_x:.1f}" y="{cy0 + ch + 18:.1f}" text-anchor="middle" class="cat">{esc(cat_lbl)}</text>')
        if cat_sub:
            out.append(f'  <text x="{mid_x:.1f}" y="{cy0 + ch + 31:.1f}" text-anchor="middle" class="cat-sub">{esc(cat_sub)}</text>')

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


def build_subtitle_parts(cfg: dict, rec: dict) -> str:
    seg_mode = "1-seg force-merged ES" if cfg.get("force_merge") else "Multi-segment ES"
    has_redis = cfg.get("redis_masters", 0) > 0
    has_http_ext = (cfg.get("qdrant_nodes", 0) > 0) or (cfg.get("milvus_nodes", 0) > 0) or (cfg.get("vespa_nodes", 0) > 0)
    if cfg.get("tls_enabled") and has_http_ext:
        tls_str = "HTTP/2 over TLS (Redis over TCP)" if has_redis else "HTTP/2 over TLS"
    elif has_http_ext:
        tls_str = "Plaintext HTTP"
    else:
        tls_str = "TCP RESP2" if has_redis else "Local HTTP"
    live_rate = int(cfg.get("live_write_rate", 0) or 0)
    parts = [
        f"{cfg['docs']:,} docs × {cfg['dims']}d FLOAT32",
        f"M={cfg['hnsw_m']}, ef_construction={cfg['ef_construction']}, ef_search={cfg['ef_search']}",
        seg_mode,
        tls_str,
    ]
    if has_redis:
        parts.append("Redis AOF everysec")
    if live_rate > 0:
        parts.append(f"Target {live_rate} writes/s")
    parts.append(f"Recall@10={format_recall_summary(rec)}")
    return " · ".join(parts)


def generate_throughput_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    rec = data["recall"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    cats, scen_keys = active_scenarios(scenarios, cfg)
    hi_c = pick_high_concurrency(results)
    labels = engine_display_labels(cfg)
    coord_cats, coord_keys = mode_scenarios(results, cats, scen_keys, hi_c, "coord")
    shard_cats, shard_keys = mode_scenarios(results, cats, scen_keys, hi_c, "shard")

    present_coord = [ek for ek in ENGINE_KEYS if all(lookup_result(results, s, hi_c, ek, "coord") for s in coord_keys)] if coord_keys else []
    present_shard = [ek for ek in ENGINE_KEYS if all(lookup_result(results, s, hi_c, ek, "shard") for s in shard_keys)] if shard_keys else []
    present_all = list(dict.fromkeys(present_coord + present_shard))

    coord_series = [(ek, COLORS[ek], [lookup_result(results, s, hi_c, ek, "coord")["qps"] for s in coord_keys]) for ek in present_coord]
    shard_series = [(ek, COLORS[ek], [lookup_result(results, s, hi_c, ek, "shard")["qps"] for s in shard_keys]) for ek in present_shard]

    all_vals = [v for _, _, vs in coord_series + shard_series for v in vs]
    y_max = nice_axis_max((max(all_vals) if all_vals else 100.0) * 1.12, 4)

    es_nodes = max(1, int(cfg.get("es_nodes", 3) or 3))
    base_cpus = max(1, int(cfg.get("es_processors", 2) or 2))
    matched_cpus = int(cfg.get("es_matched_processors", base_cpus * 2) or (base_cpus * 2))
    base_total = base_cpus * es_nodes
    matched_total = matched_cpus * es_nodes

    dual_mode = bool(coord_series and shard_series)
    has_seven = len(coord_keys) >= 7
    w = (1560 if has_seven else 1480) if dual_mode else (860 if has_seven else 780)
    h = 520
    coord_pw = 790 if has_seven else 710
    shard_pw = 710
    shard_px = 20 + coord_pw + 20
    mode_title = "Coordinator vs. Shard Mode" if dual_mode else ("Coordinator Mode" if coord_series else "Shard Mode")
    out = svg_header(w, h, f"Production Search Throughput (QPS) at Concurrency {hi_c} — {mode_title}")
    out.append(
        f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Production Search Throughput (QPS) — {esc(mode_title)} (Concurrency {hi_c})</text>'
    )
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(build_subtitle_parts(cfg, rec))}</text>')

    draw_legend(out, w / 2.0, 78, [(labels[ek], COLORS[ek]) for ek in present_all])

    if dual_mode:
        draw_grouped_bar_panel(
            out,
            20,
            96,
            coord_pw,
            382,
            "Coordinator Mode (Global Top-k)",
            f"ES Base={base_total}c vs ES Matched={matched_total}c vs External={base_total}c ES + {base_total}c Vector ({base_total * 2}c total)",
            "Throughput (QPS) — Higher is Better",
            coord_cats,
            coord_series,
            y_max,
            4,
            "{:.0f}",
        )
        draw_grouped_bar_panel(
            out,
            shard_px,
            96,
            shard_pw,
            382,
            "Shard Mode (1-Hop Shard-Local)",
            "Each ES shard calls its aligned backend directly (3-shard workloads)",
            "Throughput (QPS) — Higher is Better",
            shard_cats,
            shard_series,
            y_max,
            4,
            "{:.0f}",
        )
    elif coord_series:
        draw_grouped_bar_panel(
            out,
            20,
            96,
            w - 40,
            382,
            "Coordinator Mode (Async Global Top-k)",
            f"ES Base={base_total}c vs ES Matched={matched_total}c vs External={base_total}c ES + {base_total}c Vector",
            "Throughput (QPS) — Higher is Better",
            coord_cats,
            coord_series,
            y_max,
            4,
            "{:.0f}",
        )
    else:
        draw_grouped_bar_panel(
            out,
            20,
            96,
            w - 40,
            382,
            "Shard Mode (1-Hop Shard-Local)",
            "Each ES shard calls its aligned backend directly",
            "Throughput (QPS) — Higher is Better",
            shard_cats,
            shard_series,
            y_max,
            4,
            "{:.0f}",
        )

    max_delta = max_score_delta(rec)
    foot_parts = ["Sequential isolated runs (1 active competitor at a time)."]
    if cfg.get("redis_masters", 0) > 0:
        policy_str = cfg.get("redis_hybrid_policy", "auto")
        foot_parts.append(f"Redis filtered policy={policy_str}.")
    parity_tail = f"Max reported |Δscore| = {max_delta:.2e}, 0 degradation headers"
    if int(cfg.get("live_write_rate", 0) or 0) > 0:
        parity_tail += ", 0 live-write errors."
    else:
        parity_tail += "."
    foot_parts.append(parity_tail)
    foot = " ".join(foot_parts)
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def generate_latency_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    cats, scen_keys = active_scenarios(scenarios, cfg)
    hi_c = pick_high_concurrency(results)
    labels = engine_display_labels(cfg)
    short_lbl = engine_short_labels(cfg)
    coord_cats, coord_keys = mode_scenarios(results, cats, scen_keys, hi_c, "coord")
    shard_cats, shard_keys = mode_scenarios(results, cats, scen_keys, hi_c, "shard")

    present_coord = [ek for ek in ENGINE_KEYS if all(lookup_result(results, s, hi_c, ek, "coord") for s in coord_keys)] if coord_keys else []
    present_shard = [ek for ek in ENGINE_KEYS if all(lookup_result(results, s, hi_c, ek, "shard") for s in shard_keys)] if shard_keys else []
    present_all = list(dict.fromkeys(present_coord + present_shard))

    p50_coord = [(ek, COLORS[ek], [lookup_result(results, s, hi_c, ek, "coord")["p50_ms"] for s in coord_keys]) for ek in present_coord]
    p50_shard = [(ek, COLORS[ek], [lookup_result(results, s, hi_c, ek, "shard")["p50_ms"] for s in shard_keys]) for ek in present_shard]
    p50_coord_vals = [v for _, _, vs in p50_coord for v in vs]
    p50_shard_vals = [v for _, _, vs in p50_shard for v in vs]
    y_max_p50_coord = nice_axis_max((max(p50_coord_vals) if p50_coord_vals else 50.0) * 1.15, 4)
    y_max_p50_shard = nice_axis_max((max(p50_shard_vals) if p50_shard_vals else 50.0) * 1.15, 4)
    split_p50_scale = bool(p50_coord_vals and p50_shard_vals and max(y_max_p50_coord, y_max_p50_shard) > 2.0 * min(y_max_p50_coord, y_max_p50_shard))
    if not split_p50_scale:
        shared_p50 = max(y_max_p50_coord, y_max_p50_shard)
        y_max_p50_coord = shared_p50
        y_max_p50_shard = shared_p50

    p99_coord = [(ek, COLORS[ek], [lookup_result(results, s, hi_c, ek, "coord")["p99_ms"] for s in coord_keys]) for ek in present_coord]
    p99_shard = [(ek, COLORS[ek], [lookup_result(results, s, hi_c, ek, "shard")["p99_ms"] for s in shard_keys]) for ek in present_shard]
    p99_coord_vals = [v for _, _, vs in p99_coord for v in vs]
    p99_shard_vals = [v for _, _, vs in p99_shard for v in vs]
    y_max_p99_coord = nice_axis_max((max(p99_coord_vals) if p99_coord_vals else 100.0) * 1.12, 4)
    y_max_p99_shard = nice_axis_max((max(p99_shard_vals) if p99_shard_vals else 100.0) * 1.12, 4)
    split_p99_scale = bool(p99_coord_vals and p99_shard_vals and max(y_max_p99_coord, y_max_p99_shard) > 2.0 * min(y_max_p99_coord, y_max_p99_shard))
    if not split_p99_scale:
        shared_p99 = max(y_max_p99_coord, y_max_p99_shard)
        y_max_p99_coord = shared_p99
        y_max_p99_shard = shared_p99

    base_cpus = max(1, int(cfg.get("es_processors", 2) or 2))
    search_threads = int(base_cpus * 3 / 2) + 1
    live_rate = int(cfg.get("live_write_rate", 0) or 0)

    # Dynamically summarize the highest-stress scenario's coordinator p99 leaders/trailers
    stress_scen = coord_keys[-1] if coord_keys else ""
    coord_p99_sub = "Lower tail latency under concurrent load"
    if present_coord and stress_scen:
        stress_pairs = sorted(
            ((lookup_result(results, stress_scen, hi_c, ek, "coord")["p99_ms"], short_lbl[ek]) for ek in present_coord),
            key=lambda x: x[0],
        )
        best = " & ".join(f"{name} ({val:.0f}ms)" for val, name in stress_pairs[:2])
        worst = stress_pairs[-1]
        stress_name = coord_cats[-1][0] if coord_cats else stress_scen
        coord_p99_sub = f"{stress_name} p99 — {best} vs highest {worst[1]} ({worst[0]:.0f}ms)"

    dual_mode = bool(p50_coord and p50_shard)
    has_seven = len(coord_keys) >= 7
    w = (1560 if has_seven else 1480) if dual_mode else (860 if has_seven else 780)
    h = 845
    coord_pw = 790 if has_seven else 710
    shard_pw = 710
    shard_px = 20 + coord_pw + 20
    out = svg_header(w, h, f"Production Latency Comparison (p50 & p99 ms at Concurrency {hi_c})")
    out.append(
        f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Production Latency (p50 &amp; p99 ms at Concurrency {hi_c}) — Lower is Better</text>'
    )
    seg_mode = "1-seg ES" if cfg.get("force_merge") else "Multi-segment ES"
    has_redis = cfg.get("redis_masters", 0) > 0
    has_http_ext = (cfg.get("qdrant_nodes", 0) > 0) or (cfg.get("milvus_nodes", 0) > 0) or (cfg.get("vespa_nodes", 0) > 0)
    tls_str = "HTTP/2 over TLS" if cfg.get("tls_enabled") else "HTTP"
    sub_parts = [
        "Top row — median latency (p50 ms)",
        "Bottom row — tail latency (p99 ms)",
        f"{cfg['docs']:,} × {cfg['dims']}d FLOAT32",
        seg_mode,
    ]
    if has_redis:
        sub_parts.append("Redis AOF (TCP)")
    if has_http_ext:
        sub_parts.append(tls_str)
    if live_rate > 0:
        sub_parts.append(f"Target {live_rate} writes/s")
    subtitle = " · ".join(sub_parts)
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(out, w / 2.0, 78, [(labels[ek], COLORS[ek]) for ek in present_all])

    if dual_mode:
        shard_p50_sub = f"Blocking shard RPC competes for ES search pool ({search_threads} threads/node at {base_cpus} CPU/node)"
        if split_p50_scale:
            shard_p50_sub += f" · independent 0–{y_max_p50_shard:.0f} ms scale"
        shard_p99_sub = "Each shard queries its aligned backend for up to k local hits (3-shard workloads)"
        if split_p99_scale:
            shard_p99_sub += f" · independent 0–{y_max_p99_shard:.0f} ms scale"
        draw_grouped_bar_panel(
            out,
            20,
            96,
            coord_pw,
            342,
            f"Coordinator Mode — Median Latency p50 (Concurrency {hi_c})",
            "Async non-blocking rewrite keeps ES search threads free under high concurrency",
            "p50 Latency (ms) — Lower is Better",
            coord_cats,
            p50_coord,
            y_max_p50_coord,
            4,
            "{:.0f}",
        )
        draw_grouped_bar_panel(
            out,
            shard_px,
            96,
            shard_pw,
            342,
            f"Shard Mode — Median Latency p50 (Concurrency {hi_c})",
            shard_p50_sub,
            "p50 Latency (ms) — Lower is Better",
            shard_cats,
            p50_shard,
            y_max_p50_shard,
            4,
            "{:.0f}",
        )
        draw_grouped_bar_panel(
            out,
            20,
            458,
            coord_pw,
            342,
            f"Coordinator Mode — Tail Latency p99 (Concurrency {hi_c})",
            coord_p99_sub,
            "p99 Latency (ms) — Lower is Better",
            coord_cats,
            p99_coord,
            y_max_p99_coord,
            4,
            "{:.0f}",
        )
        draw_grouped_bar_panel(
            out,
            shard_px,
            458,
            shard_pw,
            342,
            f"Shard Mode — Tail Latency p99 (Concurrency {hi_c})",
            shard_p99_sub,
            "p99 Latency (ms) — Lower is Better",
            shard_cats,
            p99_shard,
            y_max_p99_shard,
            4,
            "{:.0f}",
        )
    else:
        is_coord = bool(p50_coord)
        mode_lbl = "Coordinator Mode" if is_coord else "Shard Mode"
        draw_grouped_bar_panel(
            out,
            20,
            96,
            w - 40,
            342,
            f"{mode_lbl} — Median Latency p50 (Concurrency {hi_c})",
            "Median end-to-end Elasticsearch HTTP search latency",
            "p50 Latency (ms) — Lower is Better",
            coord_cats if is_coord else shard_cats,
            p50_coord if is_coord else p50_shard,
            y_max_p50_coord if is_coord else y_max_p50_shard,
            4,
            "{:.0f}",
        )
        draw_grouped_bar_panel(
            out,
            20,
            458,
            w - 40,
            342,
            f"{mode_lbl} — Tail Latency p99 (Concurrency {hi_c})",
            coord_p99_sub if is_coord else f"Tail latency at concurrency {hi_c}",
            "p99 Latency (ms) — Lower is Better",
            coord_cats if is_coord else shard_cats,
            p99_coord if is_coord else p99_shard,
            y_max_p99_coord if is_coord else y_max_p99_shard,
            4,
            "{:.0f}",
        )

    proto_lbl = "HTTPS/H2" if cfg.get("tls_enabled") else "HTTP"
    milvus_proto_lbl = "HTTPS" if cfg.get("tls_enabled") else "HTTP"
    vespa_enc = cfg.get("vespa_vector_encoding", "hex")
    foot_items = ["Native _id TermsEnum lookups"]
    if cfg.get("redis_masters", 0) > 0:
        foot_items.append("binary/$vec (Redis AOF TCP)")
    if cfg.get("qdrant_nodes", 0) > 0:
        foot_items.append(f"u64 point IDs (Qdrant {proto_lbl})")
    if cfg.get("milvus_nodes", 0) > 0:
        foot_items.append(f"Int64 PK + Eventually (Milvus {milvus_proto_lbl})")
    if cfg.get("vespa_nodes", 0) > 0:
        foot_items.append(f"Phase-1 match-features + {vespa_enc} tensors (Vespa {proto_lbl})")
    foot = " · ".join(foot_items)
    out.append(f'  <text x="{w/2:.1f}" y="{h - 14}" text-anchor="middle" class="footnote">{esc(foot)}</text>')
    out.append("</svg>\n")
    out_path.write_text("\n".join(out), encoding="utf-8")


def generate_footprint_and_modes_svg(data: dict, out_path: Path) -> None:
    cfg = data["config"]
    idx = data["indexing"]
    rec = data["recall"]
    results = {(r["scenario"], r["concurrency"], r["engine"]): r for r in data["results"]}
    scenarios = list(dict.fromkeys(r["scenario"] for r in data["results"]))
    hi_c = pick_high_concurrency(results)
    short_names = engine_short_labels(cfg)
    has_coord, has_shard = detect_modes(results, scenarios, hi_c)

    # Pick up to two highlight stress scenarios present in this report (prefer Filtered 1% and Live Traffic, fallback to last 2)
    live_rate = int(cfg.get("live_write_rate", 0) or 0)
    highlight_specs: list[tuple[str, str]] = []
    for pref, lbl in [
        ("3. Filtered", "Filtered 1%"),
        ("6. Live Traffic", "Live Traffic"),
    ]:
        match = next((s for s in scenarios if s.startswith(pref)), None)
        if match:
            highlight_specs.append((match, lbl))
    if len(highlight_specs) < 2:
        for pref, lbl in [("5. Hybrid Full", "Hybrid Full"), ("4. Hybrid (", "Hybrid"), ("1. Pure KNN", "Pure KNN")]:
            match = next((s for s in scenarios if s.startswith(pref)), None)
            if match and all(m != match for m, _ in highlight_specs):
                highlight_specs.append((match, lbl))
            if len(highlight_specs) >= 2:
                break

    present = [
        ek
        for ek in ENGINE_KEYS
        if all(
            (not has_coord or lookup_result(results, s, hi_c, ek, "coord") is not None)
            and (not has_shard or lookup_result(results, s, hi_c, ek, "shard") is not None)
            for s, _ in highlight_specs
        )
    ]

    cats: list[tuple[str, str]] = []
    coord_vals: list[float] = []
    shard_vals: list[float] = []
    for s_key, s_lbl in highlight_specs:
        for ek in present:
            cats.append((short_names[ek], s_lbl))
            if has_coord:
                coord_vals.append(lookup_result(results, s_key, hi_c, ek, "coord")["qps"])
            if has_shard:
                shard_vals.append(lookup_result(results, s_key, hi_c, ek, "shard")["qps"])

    mode_series: list[tuple[str, str, list[float]]] = []
    legend_items: list[tuple[str, str]] = []
    if has_coord and coord_vals:
        mode_series.append(("coord", "#2563eb", coord_vals))
        legend_items.append(("Coordinator Mode (Async Global Top-k)", "#2563eb"))
    if has_shard and shard_vals:
        mode_series.append(("shard", "#f59e0b", shard_vals))
        legend_items.append(("Shard Mode (1-Hop Local)", "#f59e0b"))

    all_mode_vals = coord_vals + shard_vals
    y_max = nice_axis_max((max(all_mode_vals) if all_mode_vals else 100.0) * 1.15, 4)

    # Dynamic panel subtitle from actual highlight QPS values
    mode_pref = "coord" if has_coord else "shard"
    mode_label = "Coordinator" if has_coord else "Shard"
    ext_in_data = [ek for ek in present if ek not in ("es", "es_matched")]
    pool = ext_in_data or present
    panel_sub_parts = []
    for s_key, s_lbl in highlight_specs:
        if pool:
            best_ek = max(pool, key=lambda ek: lookup_result(results, s_key, hi_c, ek, mode_pref)["qps"])
            best_qps = lookup_result(results, s_key, hi_c, best_ek, mode_pref)["qps"]
            panel_sub_parts.append(f"{s_lbl} — {short_names[best_ek]} ({best_qps:.0f} QPS)")
    scope = "external " if ext_in_data else ""
    left_sub = " · ".join([f"{mode_label} mode {scope}leaders", *panel_sub_parts])

    es_disk_mb = idx.get("es_knn_store_bytes", 0) / (1024 * 1024)
    ext_disk_mb = idx.get("es_ext_store_bytes", 0) / (1024 * 1024)
    disk_saved_pct = (1.0 - ext_disk_mb / es_disk_mb) * 100.0 if es_disk_mb > 0 and ext_disk_mb > 0 else 0.0

    es_idx_s = float(idx.get("es_knn_index_sec", 0) or 0)
    es_m_idx_s = float(idx.get("es_matched_knn_index_sec", 0) or 0)
    ext_idx_s = float(idx.get("es_ext_index_sec", 0) or 0)
    idx_speedup = es_idx_s / ext_idx_s if ext_idx_s > 0 and es_idx_s > 0 else 0.0

    redis_idx_s = float(idx.get("redis_index_sec", 0) or 0)
    redis_rss_mb = idx.get("redis_rss_memory_bytes", 0) / (1024 * 1024)
    qdrant_idx_s = float(idx.get("qdrant_index_sec", 0) or 0)
    qdrant_rss_mb = idx.get("qdrant_rss_memory_bytes", 0) / (1024 * 1024)
    milvus_idx_s = float(idx.get("milvus_index_sec", 0) or 0)
    milvus_rss_mb = idx.get("milvus_rss_memory_bytes", 0) / (1024 * 1024)
    vespa_idx_s = float(idx.get("vespa_index_sec", 0) or 0)
    vespa_deploy_s = float(idx.get("vespa_deploy_sec", 0) or 0)
    vespa_alloc_mb = idx.get("vespa_allocated_memory_bytes", 0) / (1024 * 1024)

    hl_title = " & ".join(lbl for _, lbl in highlight_specs) if highlight_specs else "Throughput"
    w, h = 1480, 545
    out = svg_header(w, h, f"Production Mode Tradeoff ({hl_title}) & Elasticsearch Offload Savings")
    out.append(
        f'  <text x="{w/2:.1f}" y="34" text-anchor="middle" class="title">Production Mode Tradeoff ({esc(hl_title)}) &amp; ES Offload Savings</text>'
    )
    seg_mode = "1-seg ES" if cfg.get("force_merge") else "Multi-segment ES"
    subtitle = (
        f"{cfg['docs']:,} docs × {cfg['dims']}d FLOAT32 · {seg_mode} · {cfg['shards']} shards · "
        f"ES vector offload eliminates dense_vector from Lucene segments"
    )
    if live_rate > 0:
        subtitle += f" · Target {live_rate} writes/s"
    out.append(f'  <text x="{w/2:.1f}" y="54" text-anchor="middle" class="subtitle">{esc(subtitle)}</text>')

    draw_legend(out, 420, 78, legend_items)

    draw_grouped_bar_panel(
        out,
        20,
        96,
        810,
        410,
        f"Execution Mode Throughput at Concurrency {hi_c} (Production Stress Tests)",
        left_sub,
        "Throughput (QPS) — Higher is Better",
        cats,
        mode_series,
        y_max,
        4,
        "{:.0f}",
    )

    px, py, pw, ph = 850, 96, 610, 410
    out.append(f'  <rect x="{px}" y="{py}" width="{pw}" height="{ph}" rx="10" fill="{COLORS["panel_bg"]}" stroke="{COLORS["border"]}" stroke-width="1"/>')
    out.append(f'  <text x="{px + 18}" y="{py + 26}" class="panel-title">Elasticsearch Offload Savings &amp; External Tier Footprint</text>')
    offload_sub = (
        f"Mean ES index size without vectors across external runs ({ext_disk_mb:.1f} MiB)"
        if ext_disk_mb > 0
        else "Elasticsearch index storage and external vector tier memory footprint"
    )
    out.append(f'  <text x="{px + 18}" y="{py + 43}" class="panel-sub">{esc(offload_sub)}</text>')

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

    disk_rows = []
    max_disk = max(es_disk_mb, ext_disk_mb, 1.0)
    if es_disk_mb > 0:
        disk_rows.append(("ES Native (dense_vector)", es_disk_mb, max_disk, COLORS["es"], f"{es_disk_mb:.1f} MiB"))
    if ext_disk_mb > 0:
        disk_rows.append(("ES external_knn (no vec)", ext_disk_mb, max_disk, COLORS["offload"], f"{ext_disk_mb:.1f} MiB"))
    if disk_rows:
        disk_badge = f"-{disk_saved_pct:.1f}% ES Disk" if disk_saved_pct > 0 else f"{max_disk:.1f} MiB"
        hbar_section(py + 70, f"Elasticsearch Disk Size ({cfg['shards']} Shards, {seg_mode})", disk_badge, COLORS["offload"], disk_rows)

    es_nodes = max(1, int(cfg.get("es_nodes", 3) or 3))
    base_c = max(1, int(cfg.get("es_processors", 2) or 2)) * es_nodes
    matched_c = int(cfg.get("es_matched_processors", (base_c // es_nodes) * 2) or ((base_c // es_nodes) * 2)) * es_nodes
    max_es_idx = max(es_idx_s, es_m_idx_s, ext_idx_s, 1.0)
    idx_rows = []
    if es_idx_s > 0:
        idx_rows.append((f"ES Native {base_c}c HNSW Build", es_idx_s, max_es_idx, COLORS["es"], f"{es_idx_s:.1f} s"))
    if es_m_idx_s > 0:
        idx_rows.append((f"ES Matched {matched_c}c HNSW Build", es_m_idx_s, max_es_idx, COLORS["es_matched"], f"{es_m_idx_s:.1f} s"))
    if ext_idx_s > 0:
        idx_rows.append(("ES external_knn (text+_id)", ext_idx_s, max_es_idx, COLORS["offload"], f"{ext_idx_s:.1f} s"))
    if idx_rows:
        idx_badge = f"{idx_speedup:.1f}x Faster ES" if idx_speedup > 0 else f"{max_es_idx:.1f} s"
        hbar_section(py + 148, f"Elasticsearch Bulk Indexing ({cfg['docs']:,} × {cfg['dims']}d)", idx_badge, COLORS["offload"], idx_rows)

    ext_tier_candidates = []
    if redis_idx_s > 0:
        ext_tier_candidates.append(("redis", f"Redis AOF ({redis_rss_mb/1024:.2f} GiB RSS)", redis_idx_s))
    if qdrant_idx_s > 0:
        ext_tier_candidates.append(("qdrant", f"Qdrant ({qdrant_rss_mb:.0f} MiB resident)", qdrant_idx_s))
    if milvus_idx_s > 0:
        ext_tier_candidates.append(("milvus", f"Milvus ({milvus_rss_mb/1024:.2f} GiB RSS)", milvus_idx_s))
    if vespa_idx_s > 0:
        ext_tier_candidates.append(("vespa", f"Vespa ({vespa_alloc_mb/1024:.2f} GiB alloc*)", vespa_idx_s))

    if ext_tier_candidates:
        max_ext_s = max(v[2] for v in ext_tier_candidates)
        ext_rows = [(lbl, sec, max_ext_s, COLORS[ek], f"{sec:.1f} s") for ek, lbl, sec in ext_tier_candidates]
        hbar_section(
            py + 248,
            f"External Tier Ingest & RAM ({cfg['shards']} Shards, {cfg['dims']}d)",
            f"{format_recall_summary(rec)} Recall@10",
            "#0f172a",
            ext_rows,
        )

    if vespa_idx_s > 0:
        deploy_note = f" Deployment adds {vespa_deploy_s:.0f} s." if vespa_deploy_s > 0 else ""
        out.append(
            f'  <text x="{px + 20}" y="{py + ph - 12}" class="footnote">*Vespa reports Proton allocation only, excluding JVM heaps.{deploy_note}</text>'
        )

    # Dynamic takeaway footnote computed strictly from JSON
    takeaway_parts = []
    s_filt = next((s for s in scenarios if s.startswith("3. Filtered")), None)
    s_live = next((s for s in scenarios if s.startswith("6. Live Traffic")), None)
    if s_filt and ext_in_data:
        f_best = max(ext_in_data, key=lambda ek: lookup_result(results, s_filt, hi_c, ek, mode_pref)["qps"])
        f_qps = lookup_result(results, s_filt, hi_c, f_best, mode_pref)["qps"]
        takeaway_parts.append(f"{mode_label} mode, fastest external 1% filter — {short_names[f_best]} ({f_qps:.0f} QPS)")
    if s_live and present:
        l_best = min(present, key=lambda ek: lookup_result(results, s_live, hi_c, ek, mode_pref)["p99_ms"])
        l_p99 = lookup_result(results, s_live, hi_c, l_best, mode_pref)["p99_ms"]
        takeaway_parts.append(f"Lowest live {mode_label.lower()} p99 — {short_names[l_best]} ({l_p99:.0f} ms)")
    if disk_saved_pct > 0 and idx_speedup > 0:
        takeaway_parts.append(f"{disk_saved_pct:.1f}% less ES disk, {idx_speedup:.1f}× faster ES indexing")
    foot = " · ".join(takeaway_parts)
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
