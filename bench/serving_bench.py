"""Đồ án 6: benchmark tầng serving cho câu hỏi "top N tỉnh mưa nhiều nhất của 1 tháng"

  silver_spark : Spark cộng lại từ Silver (2,98 triệu dòng) mỗi lần hỏi     -> baseline, chưa có Gold
  gold_spark   : Spark SQL trên bảng Gold monthly_climate (4.080 dòng)       -> optimized
  gold_api     : đúng hàm của API /api/gold/top-rain (pandas đọc Gold có lọc năm/tháng)

Cùng snapshot, cùng máy, Spark local[8], không cache DataFrame. 1 vòng warm-up bỏ đi rồi đo N vòng,
mỗi vòng hỏi 1 tháng khác và chạy cả 3 cách xen kẽ để tải của máy dùng chung ảnh hưởng đều.
Lần đo chỉ hợp lệ khi 3 cách trả về cùng danh sách tỉnh và cùng lượng mưa.

    python bench/serving_bench.py             # ghi reports/cp6/benchmark.csv + benchmark_summary.json
    python bench/serving_bench.py --rounds 7
"""
import argparse
import csv
import json
import os
import statistics
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from pipeline import config as C
from pipeline.bronze import verify_bronze
from pipeline.spark_utils import get_spark
from pipeline.storage import GOLD, SERVING_SQL, SILVER, serving_from_silver

MONTHS = [(2020, 10), (2024, 9), (2017, 11), (2022, 10), (2016, 12), (2021, 6), (2019, 8), (2023, 11), (2018, 7)]
WARMUP = (2025, 7)
VARIANTS = ["silver_spark", "gold_spark", "gold_api"]


def load():
    try:
        return round(os.getloadavg()[0], 1)
    except (AttributeError, OSError):
        return None


def size_mb(path):
    return round(sum(p.stat().st_size for p in path.rglob("*.parquet")) / 1e6, 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--top", type=int, default=5)
    a = ap.parse_args()
    if a.rounds > len(MONTHS):
        raise SystemExit(f"--rounds tối đa {len(MONTHS)}")
    out = C.CP6_REPORTS
    (out / "plans").mkdir(parents=True, exist_ok=True)
    snap = verify_bronze()["snapshot_id"]

    spark = get_spark("serving-bench")
    import pyspark
    from web.app import gold_top_rain

    silver = spark.read.parquet(str(SILVER))
    spark.read.parquet(str(GOLD)).createOrReplaceTempView("gold_monthly_climate")
    threads = spark.sparkContext.defaultParallelism

    def ask(variant, year, month):
        t0 = time.perf_counter()
        if variant == "silver_spark":
            rows = [(r["location_id"], round(r["total_precip_mm"], 1))
                    for r in serving_from_silver(silver, year, month, a.top).collect()]
        elif variant == "gold_spark":
            rows = [(r["location_id"], round(r["total_precip_mm"], 1))
                    for r in spark.sql(SERVING_SQL.format(year=year, month=month, top=a.top)).collect()]
        else:
            rows = [(r["location_id"], round(r["total_precip_mm"], 1)) for r in gold_top_rain(year, month, a.top)["rows"]]
        return time.perf_counter() - t0, rows

    for name, df in (("silver_spark", serving_from_silver(silver, *MONTHS[0], a.top)),
                     ("gold_spark", spark.sql(SERVING_SQL.format(year=MONTHS[0][0], month=MONTHS[0][1], top=a.top)))):
        with (out / "plans" / f"{name}.txt").open("w", encoding="utf-8") as f, redirect_stdout(f):
            df.explain("formatted")

    load_before = load()
    for v in VARIANTS:
        ask(v, *WARMUP)
    runs = []
    for i, (year, month) in enumerate(MONTHS[:a.rounds], start=1):
        order = VARIANTS[i % 3:] + VARIANTS[:i % 3]  # đổi thứ tự mỗi vòng
        got = {}
        for v in order:
            sec, rows = ask(v, year, month)
            got[v] = (sec, rows)
        same = got["silver_spark"][1] == got["gold_spark"][1] == got["gold_api"][1]
        la = load()
        for v in VARIANTS:
            runs.append({"variant": v, "run_id": i, "year": year, "month": month, "seconds": got[v][0],
                         "valid": same, "load": la, "top1": got[v][1][0] if got[v][1] else None})
        print(f"vòng {i} {month:02d}/{year}: " + "  ".join(f"{v} {got[v][0]:.3f}s" for v in VARIANTS)
              + f"  giống nhau={same}  load={la}")
    spark.stop()

    med = {v: round(statistics.median(r["seconds"] for r in runs if r["variant"] == v and r["valid"]), 4)
           for v in VARIANTS}
    env = (f"Spark {pyspark.__version__} local[{threads}], Python {sys.version.split()[0]}, "
           f"máy dùng chung 80 lõi")
    scope = f"top {a.top} tỉnh mưa nhiều nhất của 1 tháng, collect() về driver"
    with (out / "benchmark.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["variant", "run_id", "input_snapshot", "scope", "environment",
                                          "warmup_cache_policy", "elapsed_seconds", "status", "correctness",
                                          "evidence"])
        w.writeheader()
        for r in runs:
            w.writerow({"variant": r["variant"], "run_id": r["run_id"], "input_snapshot": snap,
                        "scope": f"{scope} ({r['month']:02d}/{r['year']})",
                        "environment": env + (f", load {r['load']}" if r["load"] is not None else ""),
                        "warmup_cache_policy": "1 vòng warm-up bỏ đi; không cache DataFrame; cache OS đã nóng",
                        "elapsed_seconds": round(r["seconds"], 4), "status": "VALID" if r["valid"] else "INVALID",
                        "correctness": "3 cách cùng kết quả" if r["valid"] else "kết quả khác nhau",
                        "evidence": "reports/cp6/benchmark_summary.json"})
    summary = {
        "question": scope, "snapshot_id": snap, "rounds": a.rounds, "months": [f"{m:02d}/{y}" for y, m in MONTHS[:a.rounds]],
        "environment": env, "load_before": load_before, "load_after": load(),
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "input_size_mb": {"silver": size_mb(SILVER), "gold": size_mb(GOLD)},
        "median_s": med,
        "speedup_vs_silver": {v: round(med["silver_spark"] / med[v], 1) for v in ("gold_spark", "gold_api")},
        "all_valid": all(r["valid"] for r in runs),
        "runs": [{k: (round(v, 4) if k == "seconds" else v) for k, v in r.items()} for r in runs],
    }
    (out / "benchmark_summary.json").write_text(json.dumps(summary, indent=1, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: summary[k] for k in ("median_s", "speedup_vs_silver", "all_valid", "input_size_mb")},
                     ensure_ascii=False))
    if not summary["all_valid"]:
        raise SystemExit("có vòng đo mà 3 cách ra kết quả khác nhau")


if __name__ == "__main__":
    main()
