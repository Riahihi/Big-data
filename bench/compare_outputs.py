"""Đồ án 4: kiểm tra correctness giữa output baseline và output sau tối ưu

Đọc thẳng file Parquet bằng pandas/pyarrow (không dùng Spark) và so:
  A1. số dòng (phải = 2.980.848 và bằng nhau)
  A2. số dòng theo từng (location_id, year)
  A3. business metrics: tổng nhiệt độ, tổng mưa, số giờ thiếu / nội suy, số giá trị null
  A4. schema (tên cột + kiểu)
  A5. so khớp từng dòng sau khi sắp xếp theo (location_id, ts)
  A6. bảng quality_report giống hệt nhau

    python bench/compare_outputs.py --before ../Big-data-cp4-base --after .
"""
import argparse
import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

EXPECTED_ROWS = 2_980_848


def load(repo):
    hourly = Path(repo) / "data" / "clean" / "hourly"
    table = pq.read_table(hourly)
    df = table.to_pandas()
    # cột partition đọc ra kiểu category, đổi về kiểu thường để so sánh
    df["location_id"] = df["location_id"].astype(str)
    df["year"] = df["year"].astype(int)
    df = df.sort_values(["location_id", "ts"]).reset_index(drop=True)
    schema = {f.name: str(f.type) for f in pq.read_schema(next(hourly.rglob("*.parquet")))}
    quality = pd.read_csv(Path(repo) / "data" / "results" / "quality_report.csv")
    return df, schema, quality


def business(df):
    return {
        "rows": int(len(df)),
        "sum_temperature_2m": round(float(df["temperature_2m"].sum()), 3),
        "sum_precipitation": round(float(df["precipitation"].sum()), 3),
        "missing_rows": int(df["is_missing_row"].sum()),
        "imputed_rows": int(df["temp_imputed"].fillna(False).sum()),
        "null_cells": int(df.isna().sum().sum()),
        "distinct_locations": int(df["location_id"].nunique()),
        "min_ts": str(df["ts"].min()), "max_ts": str(df["ts"].max()),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--before", required=True)
    ap.add_argument("--after", required=True)
    ap.add_argument("--out", default="reports/correctness.json")
    a = ap.parse_args()

    b_df, b_schema, b_q = load(a.before)
    a_df, a_schema, a_q = load(a.after)
    b_counts = b_df.groupby(["location_id", "year"]).size()
    a_counts = a_df.groupby(["location_id", "year"]).size()
    b_biz, a_biz = business(b_df), business(a_df)

    checks = {
        "A1_row_count": {"before": len(b_df), "after": len(a_df),
                         "passed": len(b_df) == len(a_df) == EXPECTED_ROWS},
        "A2_rows_per_location_year": {"groups": int(len(b_counts)),
                                      "passed": bool(b_counts.equals(a_counts))},
        "A3_business_metrics": {"before": b_biz, "after": a_biz, "passed": b_biz == a_biz},
        "A4_schema": {"columns": len(b_schema), "passed": b_schema == a_schema},
        "A5_row_level_equal": {"passed": bool(b_df.equals(a_df[b_df.columns]))},
        "A6_quality_report": {"rows": int(len(b_q)), "passed": bool(b_q.equals(a_q))},
    }
    checks["all_passed"] = all(v["passed"] for v in checks.values() if isinstance(v, dict))
    Path(a.out).parent.mkdir(parents=True, exist_ok=True)
    Path(a.out).write_text(json.dumps(checks, indent=2, ensure_ascii=False), encoding="utf-8")
    for k, v in checks.items():
        if isinstance(v, dict):
            print(f"{k}: {'PASS' if v['passed'] else 'FAIL'}")
    print("ALL PASSED" if checks["all_passed"] else "CÓ KIỂM TRA FAIL")


if __name__ == "__main__":
    main()
