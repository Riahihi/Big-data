"""Tổng hợp reports/benchmark.csv: median, min, max và độ dao động của từng nhóm (baseline / after)

    python bench/summarize.py
"""
import csv
import json
import statistics
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
METRICS = ["wall_s", "executor_run_s", "window_executor_run_s", "shuffle_read_mb", "shuffle_write_mb",
           "spill_mb", "n_jobs", "n_stages", "max_task_s", "median_task_s", "rows_out"]


def main():
    rows = list(csv.DictReader(open(ROOT / "reports" / "benchmark.csv", encoding="utf-8")))
    out = {}
    for label in ("baseline", "after"):
        rs = [r for r in rows if r["label"] == label]
        out[label] = {"runs": len(rs), "commit": rs[0]["commit"],
                      "wall_s_runs": [float(r["wall_s"]) for r in rs]}
        for m in METRICS:
            v = [float(r[m]) for r in rs]
            out[label][m] = {"median": statistics.median(v), "min": min(v), "max": max(v)}
        w = out[label]["wall_s_runs"]
        # độ dao động giữa các lần chạy: (max - min) / median
        out[label]["wall_spread_pct"] = round(100 * (max(w) - min(w)) / statistics.median(w), 1)
    b, a = out["baseline"]["wall_s"]["median"], out["after"]["wall_s"]["median"]
    out["speedup_pct"] = round(100 * (b - a) / b, 1)
    out["speedup_x"] = round(b / a, 2)
    (ROOT / "reports" / "benchmark_summary.json").write_text(json.dumps(out, indent=2, ensure_ascii=False),
                                                              encoding="utf-8")
    print(json.dumps({k: (v if not isinstance(v, dict) else {m: v[m] for m in ("runs", "wall_s_runs", "wall_spread_pct")})
                      for k, v in out.items()}, ensure_ascii=False, indent=1))
    for m in METRICS:
        print(f"{m:24s} baseline {out['baseline'][m]['median']:>10}   after {out['after'][m]['median']:>10}")


if __name__ == "__main__":
    main()
