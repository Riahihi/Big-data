"""Demo 3 phút cho buổi bảo vệ: chạy cả pipeline trên bộ dữ liệu nhỏ trong thư mục tạm, không đụng data/

    python demo.py            # khoảng 1-2 phút
    python demo.py --keep     # giữ thư mục tạm, in lệnh mở web trên dữ liệu vừa chạy

1. input: 3 file gốc của fixture (Hà Nội, Huế, Đà Nẵng năm 2020, có chèn 8 lỗi) và lệnh chạy
2. log của run_pipeline.py: kiểm Bronze, làm sạch, Gold, quality gate, run_id
3. đọc Gold bằng pandas, truy vấn top mưa tháng 10/2020, so với kết quả tính tay trong expected.json
4. kết quả kiểm thử (reports/final) và benchmark (reports/cp6) đã chạy trước trên dữ liệu thật
"""
import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent
FIXTURE = ROOT / "tests" / "fixtures" / "mini"
CP6 = ROOT / "reports" / "cp6"
FINAL = ROOT / "reports" / "final"
SPARK_NOISE = re.compile(r"^\d\d/\d\d/\d\d \d\d:\d\d:\d\d (WARN|INFO)|^Setting default log level|^To adjust logging level"
                         r"|^WARNING: Using incubator|^Using Spark's default log4j|^Mở web demo")


def title(n, text):
    print(f"\n{'=' * 78}\n  BƯỚC {n}. {text}\n{'=' * 78}", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--keep", action="store_true", help="không xóa thư mục tạm sau khi chạy")
    ap.add_argument("--threads", type=int, default=4)
    args = ap.parse_args()

    box = Path(tempfile.mkdtemp(prefix="weather_demo_"))
    data, reports = box / "data", box / "reports"
    shutil.copytree(FIXTURE / "raw", data / "raw")
    shutil.copy2(FIXTURE / "manifest.jsonl", data / "manifest.jsonl")
    expected = json.loads((FIXTURE / "expected.json").read_text(encoding="utf-8"))

    title(1, "Input và lệnh chạy")
    for line in (data / "manifest.jsonl").read_text(encoding="utf-8").splitlines():
        m = json.loads(line)
        print(f"  {m['file']:26} {m['n_records']:>6} dòng  {m['bytes_gz'] / 1024:5.0f} KB  sha256 {m['sha256'][:12]}")
    print(f"  Thư mục chạy thử: {box}")
    cmd = [sys.executable, "run_pipeline.py", "--skip-ingest", "--only", "clean", "analysis", "storage",
           "--data-dir", str(data), "--reports-dir", str(reports), "--threads", str(args.threads),
           "--year", "2020", "--month", "10", "--top", "3"]
    print("  $ python run_pipeline.py --skip-ingest --only clean analysis storage \\\n"
          "      --data-dir <tạm>/data --reports-dir <tạm>/reports --year 2020 --month 10 --top 3")

    title(2, "Chạy pipeline, xem log")
    env = dict(os.environ, PYTHONUTF8="1", PYTHONUNBUFFERED="1")
    t0 = time.time()
    p = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, encoding="utf-8", errors="replace")
    run_id = None
    for line in p.stdout:
        if SPARK_NOISE.search(line):
            continue
        print("  | " + line.rstrip(), flush=True)
        m = re.search(r"run_id = (\S+)", line)
        run_id = run_id or (m.group(1) if m else None)
    code = p.wait()
    print(f"\n  mã thoát {code} sau {time.time() - t0:.0f} s")
    if code:
        print(f"  Pipeline lỗi, xem log trong {data / 'logs'}")
        sys.exit(code)

    title(3, "Gold và truy vấn serving")
    gold = pq.read_table(data / "gold" / "monthly_climate").to_pandas()
    oct20 = gold[(gold.year == 2020) & (gold.month == 10)].sort_values("total_precip_mm", ascending=False)
    print(f"  Gold: {len(gold)} dòng (3 tỉnh x 12 tháng). Tháng 10/2020:")
    table = oct20[["location_name", "total_precip_mm", "rain_days", "max_daily_precip_mm", "avg_temp_c"]]
    print(textwrap.indent(table.to_string(index=False), "  "))
    got = [(r.location_id, r.total_precip_mm) for r in oct20.head(3).itertuples()]
    want = [(r["location_id"], r["total_precip_mm"]) for r in expected["serving"]["rows"]]
    print(f"\n  Kết quả tính tay (tests/mini_oracle.py): {want}")
    print(f"  Khớp với Gold: {'CÓ' if got == want else 'KHÔNG'}")
    rec = json.loads((data / "logs" / run_id / "run.json").read_text(encoding="utf-8")) if run_id else {}
    if rec:
        print(f"  Run log: run_id {rec['run_id']}, snapshot {rec['input']['snapshot_id']}, "
              f"{rec['status']} sau {rec['elapsed_s']} s")
        for s in rec["steps"]:
            print(f"    {s['step']:9} {s['status']:8} {s['elapsed_s']:6} s  {s.get('metrics') or ''}")

    title(4, "Bằng chứng đã chạy trước trên dữ liệu thật (reports/final, reports/cp6)")
    for name in ("test-results.csv", "test-results-full.csv"):
        with (FINAL / name).open(encoding="utf-8-sig") as f:
            rows = list(csv.DictReader(f))
        print(f"  {name:22} " + "  ".join(f"{r['test_id']} {r['status']}" for r in rows))
    bm = json.loads((CP6 / "benchmark_summary.json").read_text(encoding="utf-8"))
    med, sp = bm["median_s"], bm["speedup_vs_silver"]
    print(f"  Benchmark top mưa 1 tháng (median {bm['rounds']} lần): Silver {med['silver_spark']} s, "
          f"Gold Spark SQL {med['gold_spark']} s ({sp['gold_spark']}x), API {med['gold_api'] * 1000:.0f} ms ({sp['gold_api']}x)")

    if args.keep:
        print(f"\nĐã giữ {box}. Mở web trên dữ liệu này:")
        print(f"  Linux/macOS: WEATHER_DATA_DIR={data} WEATHER_REPORTS_DIR={reports} python web/app.py")
        print(f"  PowerShell:  $env:WEATHER_DATA_DIR=\"{data}\"; $env:WEATHER_REPORTS_DIR=\"{reports}\"; python web/app.py")
    else:
        shutil.rmtree(box, ignore_errors=True)


if __name__ == "__main__":
    main()
