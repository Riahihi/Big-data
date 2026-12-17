"""Đồ án 5: chạy lại cùng snapshot -> cùng dữ liệu logic, không nhân đôi

Lấy "dấu vân tay" Silver, rejects và Gold (đọc bằng pyarrow/pandas, không qua Spark), chạy lại
clean.py + storage.py, lấy dấu vân tay lần 2 rồi so. Kiểm thêm Bronze còn nguyên sha256.

    python bench/rerun_check.py
"""
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import pandas as pd
import pyarrow.parquet as pq

from pipeline import config as C
from pipeline.bronze import verify_bronze
from pipeline.storage import GOLD, GOLD_KEY, REJECTS, SILVER


def fingerprint():
    s = pq.read_table(SILVER, columns=["location_id", "ts", "temperature_2m", "precipitation"]).to_pandas()
    s["location_id"] = s["location_id"].astype(str)
    per_loc = s.groupby("location_id").agg(rows=("ts", "size"), precip=("precipitation", "sum"),
                                           temp=("temperature_2m", "sum")).round(3)
    gold = pq.read_table(GOLD).to_pandas().sort_values(GOLD_KEY).reset_index(drop=True)
    files = [p for p in SILVER.rglob("*.parquet")]
    return {
        "silver_rows": int(len(s)),
        "silver_distinct_keys": int(len(s[["location_id", "ts"]].drop_duplicates())),
        "silver_files": len(files),
        "silver_per_location": per_loc.to_dict(orient="index"),
        "rejects_rows": int(pq.read_table(REJECTS).num_rows),
        "gold_rows": int(len(gold)),
        "gold": gold.drop(columns=[]).to_json(orient="records", force_ascii=False),
    }


def main():
    before = fingerprint()
    t = time.time()
    for script in ("pipeline/clean.py", "pipeline/storage.py"):
        r = subprocess.run([sys.executable, script], cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        if r.returncode:
            raise SystemExit(f"{script} lỗi:\n{r.stderr[-2000:]}")
    after = fingerprint()
    bronze = verify_bronze()
    res = {
        "runs": "lần 1 = output có sẵn, lần 2 = chạy lại clean.py + storage.py trên cùng snapshot",
        "snapshot_id": bronze["snapshot_id"],
        "rerun_seconds": round(time.time() - t, 1),
        "silver_rows": [before["silver_rows"], after["silver_rows"]],
        "silver_distinct_keys": [before["silver_distinct_keys"], after["silver_distinct_keys"]],
        "silver_files": [before["silver_files"], after["silver_files"]],
        "rejects_rows": [before["rejects_rows"], after["rejects_rows"]],
        "gold_rows": [before["gold_rows"], after["gold_rows"]],
        "checks": {
            "not_doubled": after["silver_rows"] == before["silver_rows"] == before["silver_distinct_keys"],
            "silver_same_per_location": before["silver_per_location"] == after["silver_per_location"],
            "rejects_same": before["rejects_rows"] == after["rejects_rows"],
            "gold_same_values": before["gold"] == after["gold"],
            "bronze_unchanged": bronze["passed"],
        },
    }
    res["passed"] = all(res["checks"].values())
    C.CP5_REPORTS.mkdir(parents=True, exist_ok=True)
    (C.CP5_REPORTS / "rerun.json").write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps({k: v for k, v in res.items()}, indent=1, ensure_ascii=False))
    if not res["passed"]:
        raise SystemExit("rerun check FAIL")


if __name__ == "__main__":
    main()
