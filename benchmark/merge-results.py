#!/usr/bin/env python3
"""
Merge sequential per-engine benchmark JSON files produced by benchmark/run-benchmark.sh into a
single unified JSON report and print the combined comparison table.

Usage:
    python3 benchmark/merge-results.py [--cpu-pin-info=...] <output_json> <part1.json> [part2.json ...]
"""

import json
import sys
from pathlib import Path

ENGINE_ORDER = [
    "es_knn",
    "es_matched_knn",
    "redis_knn",
    "qdrant_knn",
    "milvus_knn",
    "vespa_knn",
    "es_coord",
    "es_matched_coord",
    "redis_coord",
    "qdrant_coord",
    "milvus_coord",
    "vespa_coord",
    "es_shard",
    "es_matched_shard",
    "redis_shard",
    "qdrant_shard",
    "milvus_shard",
    "vespa_shard",
]


def engine_rank(name: str) -> int:
    try:
        return ENGINE_ORDER.index(name)
    except ValueError:
        return len(ENGINE_ORDER)


PARITY_CONFIG_KEYS = (
    "docs",
    "dims",
    "clusters",
    "shards",
    "hnsw_m",
    "ef_construction",
    "ef_search",
    "force_merge",
    "live_write_rate",
)


def merge_reports(parts: list[dict], cpu_pin_override: str = "", allow_config_mismatch: bool = False) -> dict:
    if not parts:
        raise ValueError("At least one partial JSON report is required")

    first_cfg = parts[0]["config"]
    if not allow_config_mismatch:
        for idx, p in enumerate(parts[1:], start=1):
            cfg = p["config"]
            for key in PARITY_CONFIG_KEYS:
                if first_cfg.get(key) != cfg.get(key):
                    raise ValueError(
                        f"Benchmark config mismatch for [{key}] between part 0 ({first_cfg.get(key)!r}) "
                        f"and part {idx} ({cfg.get(key)!r}); pass --allow-config-mismatch to override"
                    )
    merged_engines: list[str] = []
    for p in parts:
        for eng in p["config"].get("engines", []):
            if eng not in merged_engines:
                merged_engines.append(eng)
    merged_engines.sort(key=engine_rank)

    merged_cfg = dict(first_cfg)
    merged_cfg["engines"] = merged_engines
    merged_cfg["execution_strategy"] = "sequential_isolated"
    merged_modes: list[str] = []
    for p in parts:
        for m in p["config"].get("modes", []):
            if m not in merged_modes:
                merged_modes.append(m)
    if merged_modes:
        merged_cfg["modes"] = merged_modes
    merged_cfg["redis_masters"] = max((p["config"].get("redis_masters", 0) for p in parts), default=0)
    redis_policies = [p["config"].get("redis_hybrid_policy") for p in parts if p["config"].get("redis_masters", 0) > 0 and p["config"].get("redis_hybrid_policy")]
    if redis_policies:
        merged_cfg["redis_hybrid_policy"] = redis_policies[-1]
    redis_channels = [p["config"].get("channels_per_node") for p in parts if p["config"].get("redis_masters", 0) > 0 and p["config"].get("channels_per_node")]
    if redis_channels:
        merged_cfg["channels_per_node"] = redis_channels[-1]
    merged_cfg["qdrant_nodes"] = max((p["config"].get("qdrant_nodes", 0) for p in parts), default=0)
    merged_cfg["vespa_nodes"] = max((p["config"].get("vespa_nodes", 0) for p in parts), default=0)
    merged_cfg["vespa_shard_aligned"] = any(p["config"].get("vespa_shard_aligned", False) for p in parts)
    vespa_encodings = [p["config"].get("vespa_vector_encoding") for p in parts if p["config"].get("vespa_nodes", 0) > 0 and p["config"].get("vespa_vector_encoding")]
    if vespa_encodings:
        merged_cfg["vespa_vector_encoding"] = vespa_encodings[-1]
    merged_cfg["milvus_nodes"] = max((p["config"].get("milvus_nodes", 0) for p in parts), default=0)
    merged_cfg["tls_enabled"] = any(p["config"].get("tls_enabled", False) for p in parts)
    achieved_wps = [
        p["config"].get("live_write_achieved_wps", 0.0)
        for p in parts
        if p["config"].get("live_write_achieved_wps", 0.0) > 0
    ]
    if achieved_wps:
        merged_cfg["live_write_achieved_wps"] = round(sum(achieved_wps) / len(achieved_wps), 2)
    wps_by_engine: dict[str, float] = {}
    for p in parts:
        wps = p["config"].get("live_write_achieved_wps", 0.0)
        if wps > 0:
            for eng in p["config"].get("engines", []):
                base = eng.removesuffix("_coord").removesuffix("_shard")
                wps_by_engine[base] = round(wps, 2)
    if wps_by_engine:
        merged_cfg["live_write_achieved_wps_by_engine"] = wps_by_engine

    # Preserve base es_processors (from non-matched parts) and record es_matched_processors separately
    base_procs = [
        p["config"].get("es_processors", 0)
        for p in parts
        if p["config"].get("es_label", "es") != "es_matched" and p["config"].get("es_processors", 0) > 0
    ]
    matched_procs = [
        p["config"].get("es_processors", 0)
        for p in parts
        if p["config"].get("es_label") == "es_matched" and p["config"].get("es_processors", 0) > 0
    ]
    if base_procs:
        merged_cfg["es_processors"] = base_procs[0]
    if matched_procs:
        merged_cfg["es_matched_processors"] = matched_procs[0]
    merged_cfg.pop("es_label", None)

    if cpu_pin_override:
        merged_cfg["cpu_pin_info"] = cpu_pin_override

    # Merge indexing metrics: separate base es_knn_* from es_matched_knn_*, average es_ext_* across external runs
    merged_idx: dict[str, float | int] = {}
    idx_keys = [
        "es_knn_index_sec",
        "es_knn_forcemerge_sec",
        "es_knn_store_bytes",
        "es_ext_index_sec",
        "es_ext_forcemerge_sec",
        "es_ext_store_bytes",
        "redis_index_sec",
        "redis_used_memory_bytes",
        "redis_rss_memory_bytes",
        "vespa_deploy_sec",
        "vespa_index_sec",
        "vespa_used_memory_bytes",
        "vespa_allocated_memory_bytes",
        "qdrant_index_sec",
        "qdrant_used_memory_bytes",
        "qdrant_rss_memory_bytes",
        "milvus_index_sec",
        "milvus_used_memory_bytes",
        "milvus_rss_memory_bytes",
    ]
    for k in idx_keys:
        if k.startswith("es_knn_"):
            vals = [
                p.get("indexing", {}).get(k, 0)
                for p in parts
                if p.get("config", {}).get("es_label", "es") != "es_matched" and p.get("indexing", {}).get(k, 0)
            ]
        else:
            vals = [p.get("indexing", {}).get(k, 0) for p in parts if p.get("indexing", {}).get(k, 0)]
        if not vals:
            merged_idx[k] = 0
        elif k.startswith("es_ext_"):
            avg = sum(vals) / len(vals)
            merged_idx[k] = int(round(avg)) if k.endswith("_bytes") else round(avg, 3)
        else:
            merged_idx[k] = vals[0]

    # Record compute-matched ES indexing metrics separately when present
    matched_parts = [p for p in parts if p.get("config", {}).get("es_label") == "es_matched"]
    if matched_parts:
        mp_idx = matched_parts[0].get("indexing", {})
        merged_idx["es_matched_knn_index_sec"] = mp_idx.get("es_knn_index_sec", 0)
        merged_idx["es_matched_knn_forcemerge_sec"] = mp_idx.get("es_knn_forcemerge_sec", 0)
        merged_idx["es_matched_knn_store_bytes"] = mp_idx.get("es_knn_store_bytes", 0)

    # Merge recall metrics
    merged_by_engine: dict[str, dict] = {}
    for p in parts:
        for eng, rec_obj in p.get("recall", {}).get("by_engine", {}).items():
            merged_by_engine[eng] = rec_obj
    sorted_by_engine = {k: merged_by_engine[k] for k in sorted(merged_by_engine.keys(), key=engine_rank)}

    merged_recall: dict[str, object] = {}
    for prefix in ("es", "redis", "vespa", "qdrant", "milvus"):
        if prefix == "es":
            es_entries = [
                v for k, v in sorted_by_engine.items()
                if k in ("es_coord", "es_shard", "es") and v.get("recall_at_10", 0.0) > 0
            ]
            if not es_entries:
                es_entries = [
                    v for k, v in sorted_by_engine.items()
                    if k.startswith("es_") and v.get("recall_at_10", 0.0) > 0
                ]
            if es_entries:
                merged_recall["es_recall_at_10"] = min(v["recall_at_10"] for v in es_entries)
            else:
                vals = [
                    p.get("recall", {}).get("es_recall_at_10", 0.0)
                    for p in parts
                    if p.get("recall", {}).get("es_recall_at_10", 0.0) > 0
                ]
                merged_recall["es_recall_at_10"] = vals[0] if vals else 0.0
        else:
            rec_key = f"{prefix}_recall_at_10"
            delta_key = f"{prefix}_max_score_delta"
            ov_key = f"{prefix}_overlapping_pairs"
            eng_entries = [
                v for k, v in sorted_by_engine.items()
                if (k == prefix or k.startswith(f"{prefix}_")) and v.get("overlapping_pairs", 0) > 0
            ]
            if eng_entries:
                merged_recall[rec_key] = min(v.get("recall_at_10", 0.0) for v in eng_entries)
                merged_recall[delta_key] = max(v.get("max_score_delta", 0.0) for v in eng_entries)
                merged_recall[ov_key] = sum(int(v.get("overlapping_pairs", 0)) for v in eng_entries)
            else:
                matches = [p.get("recall", {}) for p in parts if p.get("recall", {}).get(ov_key, 0) > 0]
                merged_recall[rec_key] = min((m.get(rec_key, 0.0) for m in matches), default=0.0)
                merged_recall[delta_key] = max((m.get(delta_key, 0.0) for m in matches), default=0.0)
                merged_recall[ov_key] = sum(int(m.get(ov_key, 0)) for m in matches)
    if sorted_by_engine:
        merged_recall["by_engine"] = sorted_by_engine

    # Merge results preserving scenario order, deduplicating (scenario, concurrency, engine) last-writer-wins
    scenario_order: list[str] = []
    deduped_results: dict[tuple[str, int, str], dict] = {}
    for p in parts:
        for r in p.get("results", []):
            if r["scenario"] not in scenario_order:
                scenario_order.append(r["scenario"])
            deduped_results[(r["scenario"], int(r["concurrency"]), r["engine"])] = r

    all_results = list(deduped_results.values())
    all_results.sort(
        key=lambda r: (
            scenario_order.index(r["scenario"]),
            r["concurrency"],
            engine_rank(r["engine"]),
        )
    )

    return {
        "config": merged_cfg,
        "indexing": merged_idx,
        "recall": merged_recall,
        "results": all_results,
    }


def print_summary_table(merged: dict) -> None:
    results = merged["results"]
    es_base_qps: dict[tuple[str, int, str], float] = {}
    es_matched_qps: dict[tuple[str, int, str], float] = {}
    for r in results:
        eng = r["engine"]
        if eng in ("es_knn", "es_coord"):
            es_base_qps[(r["scenario"], r["concurrency"], "coord")] = r["qps"]
        elif eng == "es_shard":
            es_base_qps[(r["scenario"], r["concurrency"], "shard")] = r["qps"]
        elif eng in ("es_matched_knn", "es_matched_coord"):
            es_matched_qps[(r["scenario"], r["concurrency"], "coord")] = r["qps"]
        elif eng == "es_matched_shard":
            es_matched_qps[(r["scenario"], r["concurrency"], "shard")] = r["qps"]

    cfg = merged.get("config", {})
    es_nodes = max(1, int(cfg.get("es_nodes", 3) or 3))
    base_procs = max(1, int(cfg.get("es_processors", 2) or 2))
    matched_procs = int(cfg.get("es_matched_processors", base_procs * 2) or (base_procs * 2))
    base_hdr = f"vs ES({base_procs * es_nodes}c)"
    matched_hdr = f"vs ES({matched_procs * es_nodes}c)"

    print()
    print("================================================================================================================")
    print("  PRODUCTION SEQUENTIAL-ISOLATED BENCHMARK SUMMARY (1 active competitor at a time)")
    print("================================================================================================================")
    print(f"| Scenario | Conc | Engine | QPS | Avg (ms) | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) | {base_hdr} | {matched_hdr} |")
    print("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in results:
        eng = r["engine"]
        mode = "shard" if eng.endswith("_shard") else "coord"
        ratio_base = "-"
        ratio_matched = "-"
        if eng not in ("es_knn", "es_coord", "es_shard"):
            base = es_base_qps.get((r["scenario"], r["concurrency"], mode)) or es_base_qps.get((r["scenario"], r["concurrency"], "coord"))
            if base and base > 0:
                ratio_base = f"{r['qps'] / base:.2f}x"
        if eng not in ("es_matched_knn", "es_matched_coord", "es_matched_shard"):
            matched = es_matched_qps.get((r["scenario"], r["concurrency"], mode)) or es_matched_qps.get((r["scenario"], r["concurrency"], "coord"))
            if matched and matched > 0:
                ratio_matched = f"{r['qps'] / matched:.2f}x"
        print(
            f"| {r['scenario']} | {r['concurrency']} | {eng} | {r['qps']:.1f} | {r['avg_ms']:.2f} | "
            f"{r['p50_ms']:.2f} | {r['p95_ms']:.2f} | {r['p99_ms']:.2f} | {r['max_ms']:.2f} | {ratio_base} | {ratio_matched} |"
        )


def main() -> None:
    args = sys.argv[1:]
    cpu_pin_override = ""
    allow_mismatch = False
    filtered: list[str] = []
    for a in args:
        if a.startswith("--cpu-pin-info="):
            cpu_pin_override = a.split("=", 1)[1]
        elif a == "--allow-config-mismatch":
            allow_mismatch = True
        else:
            filtered.append(a)
    if len(filtered) < 2:
        print(
            "Usage: merge-results.py [--cpu-pin-info=...] [--allow-config-mismatch] <output_json> <part1.json> [part2.json ...]",
            file=sys.stderr,
        )
        sys.exit(1)

    out_path = Path(filtered[0])
    part_paths = [Path(p) for p in filtered[1:]]
    parts = [json.loads(p.read_text(encoding="utf-8")) for p in part_paths]
    merged = merge_reports(parts, cpu_pin_override=cpu_pin_override, allow_config_mismatch=allow_mismatch)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(merged, indent=2) + "\n", encoding="utf-8")
    print_summary_table(merged)
    print(f"\nMerged {len(parts)} sequential engine report(s) into: {out_path.resolve()}")


if __name__ == "__main__":
    main()
