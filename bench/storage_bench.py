"""Đồ án 5: benchmark CSV và Parquet trên cùng dữ liệu Silver

4 phương án, cùng 2.980.848 dòng logic:
  csv          CSV không nén, 8 file
  parquet      Parquet snappy, 8 file, không partition
  parquet_ly   Parquet partition theo location_id/year (layout Silver cũ, 340 file)
  parquet_l    Parquet partition theo location_id (layout Silver mới, 34 file)
2 truy vấn: point = 1 tỉnh x 1 năm (giống truy vấn phục vụ), scan = quét toàn bộ, gộp theo vùng x năm.
Mỗi (phương án, truy vấn): 1 warm-up không tính, 5 vòng đo có xoay thứ tự, thời gian = đọc + truy vấn + collect.
Không cache bên nào (clearCache trước mỗi lần đo). OS page cache không xóa được.

    python bench/storage_bench.py
"""
import csv
import json
import os
import platform
import shutil
import statistics
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F

from pipeline import config as C
from pipeline.spark_utils import get_spark

ROUNDS = 5
BENCH = C.DATA / "bench_cp5"
OUT = C.CP5_REPORTS
SILVER = C.CLEAN_DIR / "hourly"


def data_files(path):
    files = [p for p in Path(path).rglob("part-*") if p.is_file() and not p.name.endswith(".crc")]
    return sum(p.stat().st_size for p in files), len(files)


def q_point(df):
    return (df.filter((F.col("location_id") == "HUE") & (F.col("year") == 2020))
              .groupBy("month").agg(F.round(F.sum("precipitation"), 1).alias("precip_mm"),
                                    F.round(F.avg("temperature_2m"), 4).alias("avg_temp"))
              .orderBy("month"))


def q_scan(df):
    return (df.groupBy("region", "year").agg(F.round(F.avg("temperature_2m"), 4).alias("avg_temp"),
                                              F.round(F.sum("precipitation"), 1).alias("precip_mm"),
                                              F.count("*").alias("rows"))
              .orderBy("region", "year"))


QUERIES = {"point": q_point, "scan": q_scan}


def plan_lines(text):
    keep = ("PartitionFilters", "PushedFilters", "ReadSchema", "Location", "Batched", "Format")
    return [l.strip() for l in text.splitlines() if any(k in l for k in keep)][:8]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "plans").mkdir(exist_ok=True)
    spark = get_spark("storage-bench")
    silver = spark.read.parquet(str(SILVER))
    schema = silver.schema
    cols = silver.columns

    # chuẩn bị các phương án từ cùng 1 Silver
    if BENCH.exists():
        shutil.rmtree(BENCH)
    paths = {"csv": BENCH / "csv", "parquet": BENCH / "parquet", "parquet_ly": BENCH / "parquet_ly", "parquet_l": SILVER}
    flat = silver.repartition(8)
    flat.write.mode("overwrite").option("header", True).option("compression", "none").csv(str(paths["csv"]))
    flat.write.mode("overwrite").option("compression", "snappy").parquet(str(paths["parquet"]))
    silver.repartition("location_id", "year").write.mode("overwrite").option("compression", "snappy") \
        .partitionBy("location_id", "year").parquet(str(paths["parquet_ly"]))

    def read(kind):
        if kind == "csv":
            return spark.read.schema(schema).option("header", True).csv(str(paths[kind]))
        return spark.read.parquet(str(paths[kind])).select(*cols)

    kinds = list(paths)
    load_start = os.getloadavg()[0]

    # warm-up, kiểm kết quả giống nhau giữa các phương án, lưu plan
    expected, plans, files_read = {}, {}, {}
    for qn, q in QUERIES.items():
        ref = None
        for kind in kinds:
            rows = [tuple(r) for r in q(read(kind)).collect()]
            if ref is None:
                ref = rows
            assert rows == ref, f"kết quả {qn} của {kind} khác phương án đầu"
            plan_file = OUT / "plans" / f"plan_{qn}_{kind}.txt"
            with plan_file.open("w", encoding="utf-8") as f, redirect_stdout(f):
                q(read(kind)).explain("formatted")
            plans[f"{qn}/{kind}"] = plan_lines(plan_file.read_text(encoding="utf-8"))
        expected[qn] = ref
    for kind in kinds:
        d = read(kind).filter((F.col("location_id") == "HUE") & (F.col("year") == 2020))
        files_read[kind] = d.select(F.input_file_name()).distinct().count()

    # đo: 5 vòng, xoay thứ tự phương án mỗi vòng
    runs = []
    for i in range(ROUNDS):
        order = kinds[i % len(kinds):] + kinds[:i % len(kinds)]
        for qn, q in QUERIES.items():
            for pos, kind in enumerate(order):
                spark.catalog.clearCache()
                t = time.perf_counter()
                rows = [tuple(r) for r in q(read(kind)).collect()]
                sec = time.perf_counter() - t
                assert rows == expected[qn]
                size, n = data_files(paths[kind])
                runs.append({"query": qn, "format": kind, "round": i + 1, "order_pos": pos + 1,
                             "seconds": round(sec, 4), "bytes": size, "files": n})
    with (OUT / "benchmark.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(runs[0]))
        w.writeheader()
        w.writerows(runs)

    summary = {"layouts": {}, "queries": {}}
    csv_bytes = data_files(paths["csv"])[0]
    for kind in kinds:
        size, n = data_files(paths[kind])
        summary["layouts"][kind] = {"bytes": size, "mb": round(size / 1e6, 1), "files": n,
                                    "avg_file_kb": round(size / n / 1024, 1),
                                    "saving_vs_csv_pct": round(100 * (csv_bytes - size) / csv_bytes, 1),
                                    "files_read_point_query": files_read[kind]}
    for qn in QUERIES:
        med = {k: statistics.median(r["seconds"] for r in runs if r["query"] == qn and r["format"] == k) for k in kinds}
        summary["queries"][qn] = {k: {"median_s": round(med[k], 3),
                                      "runs_s": [r["seconds"] for r in runs if r["query"] == qn and r["format"] == k],
                                      "speedup_vs_csv": round(med["csv"] / med[k], 2)} for k in kinds}
        summary["queries"][qn]["result_rows"] = len(expected[qn])
    summary["plans"] = plans
    summary["environment"] = {
        "spark": spark.version, "python": platform.python_version(), "master": spark.sparkContext.master,
        "driver_memory": spark.conf.get("spark.driver.memory"),
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "codec": {"csv": "none", "parquet": "snappy"}, "rounds": ROUNDS, "warmup": "1 lần mỗi (phương án, truy vấn)",
        "cache": "clearCache trước mỗi lần đo; OS page cache không xóa", "load_avg_start": round(load_start, 1),
        "load_avg_end": round(os.getloadavg()[0], 1), "machine_logical_cores": os.cpu_count(),
    }
    (OUT / "benchmark_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: v for k, v in summary.items() if k != "plans"}, indent=1, ensure_ascii=False))
    spark.stop()


if __name__ == "__main__":
    main()
