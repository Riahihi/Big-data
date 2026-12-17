"""Đồ án 5: Bronze -> Silver -> Gold -> Serving

Bronze : data/raw/<ID>/<ID>_<năm>.json.gz + data/manifest.jsonl (giữ nguyên, chỉ kiểm sha256)
Silver : data/clean/hourly (do clean.py ghi, 1 dòng = 1 tỉnh x 1 giờ, khóa (location_id, ts))
         data/clean/rejects (dòng bị loại kèm lý do)
Gold   : data/gold/monthly_climate (1 dòng = 1 tỉnh x 1 tháng)
Serving: Spark SQL trên Gold, vd top tỉnh mưa nhiều nhất của 1 tháng

Lượng mưa và nhiệt độ được cộng ở dạng số nguyên (đơn vị 0,1 mm / 0,1 °C) để đối soát
Gold với Silver chính xác tuyệt đối, không lệch do làm tròn số thực.

Đồ án 6: Gold ghi vào thư mục tạm, 9 kiểm tra đạt hết mới thay bảng Gold cũ.

Chạy sau clean.py và analysis.py:  python pipeline/storage.py --year 2024 --month 9 --top 5
"""
import argparse
import json
import sys
import time
from contextlib import redirect_stdout
from datetime import datetime
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline import config as C
from pipeline.bronze import BronzeError, require_bronze
from pipeline.publish import discard, publish, staging
from pipeline.spark_utils import get_spark

SILVER = C.CLEAN_DIR / "hourly"
REJECTS = C.CLEAN_DIR / "rejects"
GOLD = C.GOLD_DIR / "monthly_climate"
OUT = C.CP5_REPORTS
GOLD_KEY = ["location_id", "year", "month"]
GOLD_COLS = ["location_id", "location_name", "region", "year", "month",
             "n_hours", "temp_sum_tenths", "avg_temp_c", "min_temp_c", "max_temp_c",
             "precip_tenths", "total_precip_mm", "rain_days", "max_daily_precip_mm", "hot_days",
             "n_days", "n_complete_days", "is_complete_month", "snapshot_id"]


# ---------- Gold ----------
def with_tenths(silver: DataFrame) -> DataFrame:
    return (silver.withColumn("precip_t", F.round(F.col("precipitation") * 10).cast("long"))
                  .withColumn("temp_t", F.round(F.col("temperature_2m") * 10).cast("long")))


def build_gold(silver: DataFrame, snapshot_id: str) -> DataFrame:
    """Bảng tháng: nhiệt độ theo ngày của thời điểm đo, mưa theo precip_date (giờ H là mưa của giờ trước)"""
    h = with_tenths(silver)
    temp_m = h.groupBy("location_id", "location_name", "region", "year", "month").agg(
        F.count("temp_t").alias("n_hours"),
        F.sum("temp_t").alias("temp_sum_tenths"),
        F.min("temperature_2m").alias("min_temp_c"),
        F.max("temperature_2m").alias("max_temp_c"),
    )
    daily_t = h.groupBy("location_id", "date").agg(F.max("temperature_2m").alias("t_max"),
                                                  F.count("temp_t").alias("n_t"))
    daily_p = h.groupBy("location_id", F.col("precip_date").alias("date")).agg(F.sum("precip_t").alias("p_t"),
                                                                              F.count("precip_t").alias("n_p"))
    # left join từ ngày của nhiệt độ: bỏ ngày mưa 31/12/2015 (chỉ có giá trị 00:00 ngày 1/1/2016)
    daily = (daily_t.join(daily_p, ["location_id", "date"], "left").fillna({"n_p": 0, "p_t": 0})
             .withColumn("year", F.year("date")).withColumn("month", F.month("date"))
             .withColumn("complete", (F.col("n_p") == 24) & (F.col("n_t") == 24)))
    day_m = daily.groupBy("location_id", "year", "month").agg(
        F.sum("p_t").alias("precip_tenths"),
        F.sum((F.col("p_t") >= 10).cast("int")).alias("rain_days"),  # ngày mưa >= 1 mm
        F.max("p_t").alias("max_daily_tenths"),
        F.sum((F.col("t_max") >= 35).cast("int")).alias("hot_days"),  # ngày nắng nóng, QĐ 18/2021
        F.count("*").alias("n_days"),
        F.sum(F.col("complete").cast("int")).alias("n_complete_days"),
    )
    return (temp_m.join(day_m, GOLD_KEY, "inner")
            .withColumn("avg_temp_c", F.round(F.col("temp_sum_tenths") / F.col("n_hours") / 10, 2))
            .withColumn("total_precip_mm", F.col("precip_tenths") / 10)
            .withColumn("max_daily_precip_mm", F.col("max_daily_tenths") / 10)
            .withColumn("is_complete_month", F.col("n_days") == F.col("n_complete_days"))
            .withColumn("snapshot_id", F.lit(snapshot_id))
            .select(*GOLD_COLS))


def write_gold(gold: DataFrame, path=GOLD):
    # bảng nhỏ (34 tỉnh x 120 tháng) nên ghi 1 file, không partition: partition theo năm/tháng sẽ ra 120 file rất nhỏ
    gold.coalesce(1).write.mode("overwrite").parquet(str(path))


# ---------- Serving ----------
SERVING_SQL = """
SELECT location_id, location_name, region, total_precip_mm, rain_days, max_daily_precip_mm, is_complete_month
FROM gold_monthly_climate
WHERE year = {year} AND month = {month}
ORDER BY total_precip_mm DESC, location_id
LIMIT {top}
"""


def serving_from_silver(silver: DataFrame, year, month, top):
    """Tính lại cùng câu hỏi trực tiếp từ Silver (không qua Gold) để kiểm chứng kết quả phục vụ"""
    h = with_tenths(silver).filter((F.year("precip_date") == year) & (F.month("precip_date") == month))
    agg = h.groupBy("location_id").agg((F.sum("precip_t") / 10).alias("total_precip_mm"))
    return agg.orderBy(F.col("total_precip_mm").desc(), "location_id").limit(top)


def same(a: DataFrame, b: DataFrame, cols) -> bool:
    a, b = a.select(*cols), b.select(*cols)
    return a.exceptAll(b).limit(1).count() == 0 and b.exceptAll(a).limit(1).count() == 0


def gold_frame(df: DataFrame):
    """Gold dạng pandas, sắp theo khóa, để so sánh 2 lần build"""
    return df.select(*GOLD_COLS).toPandas().sort_values(GOLD_KEY).reset_index(drop=True)


def explain_to(df: DataFrame, path: Path):
    with path.open("w", encoding="utf-8") as f, redirect_stdout(f):
        df.explain("formatted")


# ---------- Báo cáo bố cục lưu trữ ----------
def short_path(path: Path):
    """Đường dẫn tương đối để ghi vào báo cáo (không lộ thư mục home)"""
    for base in (C.ROOT, C.DATA.parent):
        try:
            return path.relative_to(base).as_posix()
        except ValueError:
            pass
    return path.name


def layout(path: Path):
    files = [p for p in path.rglob("*") if p.is_file() and not p.name.startswith(".") and p.name != "_SUCCESS"]
    size = sum(p.stat().st_size for p in files)
    dirs = {p.parent for p in files}
    return {"path": short_path(path), "files": len(files), "bytes": size,
            "avg_file_kb": round(size / len(files) / 1024, 1) if files else 0, "leaf_dirs": len(dirs)}


def missing_inputs():
    need = [SILVER, REJECTS, C.RESULTS_DIR / "clean_stats.json",
            C.RESULTS_DIR / "q1_monthly_temp_full", C.RESULTS_DIR / "q2_monthly_precip_full"]
    return [short_path(p) for p in need if not p.exists()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, default=2024)
    ap.add_argument("--month", type=int, default=9, choices=range(1, 13), metavar="{1..12}")
    ap.add_argument("--top", type=int, default=5)
    a = ap.parse_args()
    t0 = time.time()

    # kiểm đầu vào trước khi bật Spark: sai thì dừng, Gold cũ giữ nguyên
    try:
        bronze = require_bronze()
    except BronzeError as e:
        raise SystemExit(f"storage dừng, Gold cũ giữ nguyên: {e}")
    if a.year not in bronze["years"]:
        raise SystemExit(f"storage dừng: snapshot không có năm {a.year} "
                         f"(chỉ có {bronze['years'][0]}-{bronze['years'][-1]})")
    if not 1 <= a.top <= len(bronze["locations"]):
        raise SystemExit(f"storage dừng: --top phải trong 1..{len(bronze['locations'])}")
    lacking = missing_inputs()
    if lacking:
        raise SystemExit(f"storage dừng: thiếu {lacking}, hãy chạy clean.py và analysis.py trước")
    clean_stats = json.loads((C.RESULTS_DIR / "clean_stats.json").read_text(encoding="utf-8"))
    if clean_stats.get("snapshot_id") != bronze["snapshot_id"]:
        raise SystemExit(f"storage dừng: Silver dựng từ snapshot {clean_stats.get('snapshot_id')}, "
                         f"Bronze hiện tại là {bronze['snapshot_id']}, hãy chạy lại clean.py")
    OUT.mkdir(parents=True, exist_ok=True)

    spark = get_spark("storage")
    silver = spark.read.parquet(str(SILVER))
    rejects = spark.read.parquet(str(REJECTS))

    # Gold: build 2 lần vào cùng thư mục tạm (overwrite) để chứng minh chạy lại không nhân đôi
    gold_tmp = staging(GOLD)
    write_gold(build_gold(silver, bronze["snapshot_id"]), gold_tmp)
    first = gold_frame(spark.read.parquet(str(gold_tmp)))  # chụp lần 1 ra pandas vì lần 2 ghi đè cùng thư mục
    write_gold(build_gold(silver, bronze["snapshot_id"]), gold_tmp)
    gold = spark.read.parquet(str(gold_tmp))
    gold.createOrReplaceTempView("gold_monthly_climate")

    # Serving
    sql = SERVING_SQL.format(year=a.year, month=a.month, top=a.top)
    served = spark.sql(sql)
    served_rows = [r.asDict() for r in served.collect()]
    expected = serving_from_silver(silver, a.year, a.month, a.top)
    explain_to(served, OUT / "plan_serving.txt")

    # Quality gate
    s = with_tenths(silver)
    sil = s.agg(
        F.count("*").alias("rows"),
        F.sum((~F.col("is_missing_row")).cast("long")).alias("accepted"),
        F.sum(F.col("is_missing_row").cast("long")).alias("filled_missing"),
        F.count("temp_t").alias("temp_values"),
        F.sum("temp_t").alias("temp_sum"),
        F.sum(F.when(F.col("ts").isNull() | F.col("location_id").isNull(), 1).otherwise(0)).alias("null_keys"),
    ).first()
    distinct_keys = silver.select("location_id", "ts").distinct().count()
    first_date = silver.agg(F.min("date")).first()[0]
    sil_precip = s.filter(F.col("precip_date") >= F.lit(first_date)).agg(F.sum("precip_t")).first()[0]
    g = gold.agg(F.count("*").alias("rows"), F.sum("n_hours").alias("n_hours"),
                 F.sum("temp_sum_tenths").alias("temp_sum"), F.sum("precip_tenths").alias("precip")).first()
    gold_keys = gold.select(*GOLD_KEY).distinct().count()
    n_rejects = rejects.count()
    input_rows = clean_stats["raw_rows"]

    # đối chiếu với bảng câu 1, câu 2 của checkpoint 3 (tính bằng đường khác, có làm tròn)
    q1 = spark.read.parquet(str(C.RESULTS_DIR / "q1_monthly_temp_full")).select(*GOLD_KEY, F.col("avg_temp_c").alias("q1_avg"))
    q2 = spark.read.parquet(str(C.RESULTS_DIR / "q2_monthly_precip_full")).select(*GOLD_KEY, F.col("total_precip_mm").alias("q2_p"))
    cmp = gold.join(q1, GOLD_KEY).join(q2, GOLD_KEY).agg(
        F.count("*").alias("n"),
        # so giá trị chưa làm tròn của Gold với q1 (đã làm tròn 2 số) -> lệch tối đa 0,005
        F.max(F.abs(F.col("temp_sum_tenths") / F.col("n_hours") / 10 - F.col("q1_avg"))).alias("max_temp_diff"),
        F.max(F.abs(F.col("total_precip_mm") - F.col("q2_p"))).alias("max_precip_diff")).first()

    checks = {
        "B1_bronze_sha256": {"files": bronze["files"], "passed": bronze["passed"]},
        "S1_input_reconciliation": {
            "input": input_rows, "manifest_rows": bronze["rows_in_manifest"], "accepted": sil["accepted"],
            "rejected": n_rejects, "formula": "input = accepted + rejected",
            "passed": input_rows == bronze["rows_in_manifest"] == sil["accepted"] + n_rejects},
        "S2_silver_rows": {"silver_rows": sil["rows"], "accepted": sil["accepted"],
                           "filled_missing_hours": sil["filled_missing"],
                           "passed": sil["rows"] == sil["accepted"] + sil["filled_missing"]},
        "S3_key_unique": {"key": "(location_id, ts)", "rows": sil["rows"], "distinct": distinct_keys,
                          "null_keys": sil["null_keys"],
                          "passed": distinct_keys == sil["rows"] and sil["null_keys"] == 0},
        "G1_gold_grain_unique": {"key": "(location_id, year, month)", "rows": g["rows"], "distinct": gold_keys,
                                 "expected": bronze["files"] * 12,  # 1 file gốc = 1 tỉnh x 1 năm = 12 tháng
                                 "passed": g["rows"] == gold_keys == bronze["files"] * 12},
        "G2_gold_kpi_vs_silver": {
            "hours": [g["n_hours"], sil["temp_values"]],
            "temp_sum_tenths": [g["temp_sum"], sil["temp_sum"]],
            "precip_tenths": [g["precip"], sil_precip],
            "passed": g["n_hours"] == sil["temp_values"] and g["temp_sum"] == sil["temp_sum"] and g["precip"] == sil_precip},
        "G3_gold_vs_checkpoint3_tables": {
            "keys_matched": cmp["n"], "max_abs_diff_avg_temp_c": round(cmp["max_temp_diff"], 4),
            "max_abs_diff_total_precip_mm": round(cmp["max_precip_diff"], 4),
            "passed": cmp["n"] == g["rows"] and cmp["max_temp_diff"] <= 0.0051 and cmp["max_precip_diff"] <= 0.051},
        "SV1_serving_equals_silver": {"rows": len(served_rows),
                                      "passed": len(served_rows) > 0
                                      and same(served, expected, ["location_id", "total_precip_mm"])},
        "R1_gold_rerun_same": {"rows_run1": len(first), "rows_run2": g["rows"],
                               "passed": len(first) == g["rows"] and first.equals(gold_frame(gold))},
    }
    checks["all_passed"] = all(v["passed"] for v in checks.values() if isinstance(v, dict))
    checks["snapshot_id"] = bronze["snapshot_id"]
    (OUT / "quality.json").write_text(json.dumps(checks, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    for k, v in checks.items():
        if isinstance(v, dict):
            print(f"{k}: {'PASS' if v['passed'] else 'FAIL'}")
    if not checks["all_passed"]:
        spark.stop()
        discard(gold_tmp)
        raise SystemExit(f"Quality gate FAIL, không thay Gold cũ – xem {short_path(OUT / 'quality.json')}")

    publish(gold_tmp, GOLD)
    gold = spark.read.parquet(str(GOLD))
    gen = datetime.now().isoformat(timespec="seconds")
    (OUT / "serving.json").write_text(json.dumps({
        "question": f"Top {a.top} tỉnh/thành có tổng lượng mưa lớn nhất tháng {a.month}/{a.year}",
        "query": sql.strip(), "unit": "mm (tổng lượng mưa tháng)", "source_table": short_path(GOLD),
        "snapshot_id": bronze["snapshot_id"], "generated_at": gen, "rows": served_rows,
    }, indent=2, ensure_ascii=False, default=str), encoding="utf-8")

    # mẫu dữ liệu và bố cục thư mục để nộp làm bằng chứng
    silver.filter((F.col("location_id") == "HUE") & (F.col("date") == F.lit("2020-10-17").cast("date"))) \
          .orderBy("ts").limit(12).toPandas().to_csv(OUT / "silver_sample.csv", index=False, encoding="utf-8-sig")
    gold.filter((F.col("location_id") == "HUE") & (F.col("year") == 2020)).orderBy("month").toPandas() \
        .to_csv(OUT / "gold_sample.csv", index=False, encoding="utf-8-sig")
    bronze_layout = {"path": short_path(C.RAW_DIR), "files": bronze["files"], "bytes": bronze["bytes_gz"],
                     "avg_file_kb": round(bronze["bytes_gz"] / bronze["files"] / 1024, 1),
                     "leaf_dirs": len(bronze["locations"])}
    summary = {
        "snapshot_id": bronze["snapshot_id"], "generated_at": gen,
        "layers": {"bronze": bronze_layout, "silver": layout(SILVER), "silver_rejects": layout(REJECTS),
                   "gold": layout(GOLD)},
        "schemas": {"silver": silver.schema.simpleString(), "gold": gold.schema.simpleString()},
        "rows": {"bronze": bronze["rows_in_manifest"], "silver": sil["rows"], "rejects": n_rejects, "gold": g["rows"]},
        "elapsed_s": round(time.time() - t0, 1),
    }
    (OUT / "storage_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")

    print(json.dumps(served_rows, ensure_ascii=False, default=str))
    spark.stop()
    print("ALL PASSED")


if __name__ == "__main__":
    main()
