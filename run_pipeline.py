"""Chạy pipeline bằng một lệnh

    python run_pipeline.py --check                                    # kiểm tra Python, Java, PySpark, dữ liệu
    python run_pipeline.py --skip-ingest --only clean analysis storage # Bronze -> Silver -> Gold -> serving
    python run_pipeline.py --skip-ingest                              # chạy hết, không gọi API
    python run_pipeline.py                                            # tải lại dữ liệu rồi chạy hết

Các bước: ingest, daily, clean, analysis, advanced, verify, benchmark, figures, report, storage, storage_bench,
serving_bench

Tham số khác:
    --data-dir D --reports-dir R   đọc/ghi ở thư mục khác (test trong sandbox, không đụng data/ thật)
    --year Y --month M --top N     câu hỏi serving của bước storage (mặc định 2024, 9, 5)
    --threads N                    số luồng Spark local (mặc định 8)

Mỗi lần chạy có một run_id. Log ở <data>/logs/runs.jsonl (1 dòng/lần chạy) và <data>/logs/<run_id>/.
Mã thoát: 0 = thành công, 2 = môi trường hoặc tham số sai, còn lại = mã lỗi của bước bị hỏng.
"""
import argparse
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent

# khóa, mô tả, lệnh, có dùng Spark không
STEPS = [
    ("ingest", "Thu thập & lưu dữ liệu gốc", ["pipeline/ingest.py"], False),
    ("daily", "Tải daily API để đối chiếu", ["pipeline/ingest.py", "--daily-check"], False),
    ("clean", "Làm sạch & ghi Silver", ["pipeline/clean.py"], True),
    ("analysis", "Ba câu hỏi phân tích", ["pipeline/analysis.py"], True),
    ("advanced", "Phân tích mở rộng", ["pipeline/advanced.py"], True),
    ("verify", "Kiểm chứng độc lập", ["pipeline/verify.py"], False),
    ("benchmark", "Đo hiệu năng (Mức B)", ["pipeline/benchmark.py"], True),
    ("figures", "Vẽ biểu đồ", ["pipeline/figures.py"], False),
    ("report", "Tạo báo cáo Checkpoint 3", ["pipeline/checkpoint_report.py"], False),
    ("storage", "Gold + serving + quality gate", ["pipeline/storage.py"], True),
    ("storage_bench", "Benchmark CSV/Parquet trên Silver", ["bench/storage_bench.py"], True),
    ("serving_bench", "Benchmark serving: Silver / Gold / API", ["bench/serving_bench.py"], True),
]
MIN_PY, MIN_JAVA = (3, 12), 17


# ---------- log không chứa thông tin cá nhân ----------
def make_redactor():
    home = str(Path.home())
    pairs = [(home, "~"), (home.replace("\\", "/"), "~")] if len(home) > 3 else []
    user = os.environ.get("USER") or os.environ.get("USERNAME") or ""
    pat = re.compile(r"(?<![A-Za-z0-9])" + re.escape(user) + r"(?![A-Za-z0-9])") if len(user) >= 3 else None

    def redact(text):
        for a, b in pairs:
            text = text.replace(a, b)
        return pat.sub("<user>", text) if pat else text
    return redact


redact = make_redactor()


def show(path: Path):
    try:
        return path.resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return redact(str(path))


def git_commit():
    try:
        sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True, timeout=10)
        if sha.returncode:
            return "unknown"
        code = ["pipeline", "bench", "web", "tests", "run_pipeline.py", "requirements.txt"]
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no", "--", *code],
                               cwd=ROOT, capture_output=True, text=True, timeout=10).stdout.strip()
        return sha.stdout.strip() + ("-dirty" if dirty else "")
    except (OSError, subprocess.TimeoutExpired):
        return "unknown"


# ---------- kiểm tra môi trường ----------
def java_version():
    exe = None
    if os.environ.get("JAVA_HOME"):
        cand = Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if os.name == "nt" else "java")
        exe = str(cand) if cand.exists() else None
    exe = exe or shutil.which("java")
    if not exe:
        return None, "không tìm thấy java (cài JDK 17 và thêm vào PATH hoặc đặt JAVA_HOME)"
    try:
        out = subprocess.run([exe, "-version"], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.TimeoutExpired) as e:
        return None, f"không chạy được {exe}: {e}"
    text = out.stderr + out.stdout
    m = re.search(r'version "(\d+)(?:\.(\d+))?', text)
    if not m:
        return None, text.strip().splitlines()[0] if text.strip() else "không đọc được phiên bản java"
    major = int(m.group(1)) if m.group(1) != "1" else int(m.group(2) or 0)
    return major, text.strip().splitlines()[0]


def preflight(need_spark, need_data):
    """Trả về (danh sách dòng kiểm tra, thông tin môi trường, input snapshot)"""
    rows, env, snap = [], {}, None
    py = sys.version_info
    env["python"] = platform.python_version()
    ok = py[:2] >= MIN_PY
    rows.append(("Python", env["python"], ok, "" if ok else "cần Python 3.12 (numpy/scipy trong requirements.txt cần >= 3.12)"))
    try:
        import pyspark
        env["pyspark"] = pyspark.__version__
        rows.append(("PySpark", pyspark.__version__, True, ""))
    except ImportError:
        env["pyspark"] = None
        rows.append(("PySpark", "chưa cài", not need_spark, "chạy: pip install -r requirements.txt"))
    if need_spark:
        major, text = java_version()
        env["java"] = major
        ok = major is not None and major >= MIN_JAVA
        rows.append(("Java", redact(text), ok, "" if ok else "Spark 4 cần Java 17 hoặc 21"))
    env["os"] = f"{platform.system()} {platform.release()}"
    if need_data:
        from pipeline.bronze import BronzeError, problems, verify_bronze
        try:
            b = verify_bronze()
            snap = {"snapshot_id": b["snapshot_id"], "files": b["files"], "rows": b["rows_in_manifest"],
                    "bronze_ok": b["passed"]}
            text = f"manifest {b['files']} file gốc, {b['rows_in_manifest']:,} dòng, snapshot {b['snapshot_id']}"
            rows.append(("Bronze", text, b["passed"], "; ".join(problems(b))))
        except BronzeError as e:
            rows.append(("Bronze", "không đọc được", False, str(e)))
    return rows, env, snap


def print_checks(rows):
    for name, value, ok, hint in rows:
        print(f"  {'OK ' if ok else 'LỖI'}  {name:<8} {value}" + (f"  -> {hint}" if hint else ""))


# ---------- số liệu của từng bước (đọc từ file output) ----------
def step_metrics(key, since):
    from pipeline import config as C

    def fresh(p):
        return p.exists() and p.stat().st_mtime >= since - 1

    def rows(p):
        import pyarrow.parquet as pq
        return pq.read_table(p, columns=[]).num_rows if p.exists() else None

    m = {}
    try:
        if key == "clean" and fresh(C.RESULTS_DIR / "clean_stats.json"):
            s = json.loads((C.RESULTS_DIR / "clean_stats.json").read_text(encoding="utf-8"))
            for k in ("snapshot_id", "raw_rows", "accepted_rows", "rejected_rows", "clean_rows", "missing_rows",
                      "rows_imputed", "out_of_range_total"):
                m[k] = s.get(k)
        elif key == "analysis":
            m["daily_rows"] = rows(C.CLEAN_DIR / "daily")
            m["q1_rows"] = rows(C.RESULTS_DIR / "q1_monthly_temp_full")
            m["q2_rows"] = rows(C.RESULTS_DIR / "q2_monthly_precip_full")
        elif key == "storage":
            q = C.CP5_REPORTS / "quality.json"
            if fresh(q):
                qq = json.loads(q.read_text(encoding="utf-8"))
                checks = [v for v in qq.values() if isinstance(v, dict)]
                m["quality"] = f"{sum(c['passed'] for c in checks)}/{len(checks)} PASS"
            if fresh(C.CP5_REPORTS / "storage_summary.json"):
                sm = json.loads((C.CP5_REPORTS / "storage_summary.json").read_text(encoding="utf-8"))
                m["gold_rows"] = sm["rows"]["gold"]
            if fresh(C.CP5_REPORTS / "serving.json"):
                sv = json.loads((C.CP5_REPORTS / "serving.json").read_text(encoding="utf-8"))
                m["serving_rows"] = len(sv["rows"])
                m["serving_top1"] = sv["rows"][0]["location_id"] if sv["rows"] else None
    except (OSError, ValueError, KeyError) as e:
        m["metrics_error"] = str(e)[:200]
    return m


def last_error(lines):
    for line in reversed(lines):
        if re.search(r"(Error|Exception|dừng|FAIL|Traceback)", line):
            return line.strip()[:500]
    return next((x.strip()[:500] for x in reversed(lines) if x.strip()), "")


def run_step(cmd, env, log_path):
    tail = deque(maxlen=60)
    with log_path.open("w", encoding="utf-8") as log:
        log.write("$ python " + " ".join(cmd[1:]) + "\n")
        proc = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, encoding="utf-8", errors="replace", bufsize=1)
        try:
            for line in proc.stdout:
                sys.stdout.write(line)
                sys.stdout.flush()
                line = redact(line)
                log.write(line)
                tail.append(line.rstrip())
            code = proc.wait()
        except KeyboardInterrupt:
            proc.terminate()
            proc.wait()
            raise
    return code, list(tail)


def main():
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--check", action="store_true", help="chỉ kiểm tra môi trường và dữ liệu rồi thoát")
    ap.add_argument("--skip-ingest", action="store_true", help="không gọi API, dùng dữ liệu gốc đã tải")
    ap.add_argument("--only", nargs="+", choices=[s[0] for s in STEPS], help="chỉ chạy các bước này")
    ap.add_argument("--data-dir", type=Path, help="thư mục dữ liệu (mặc định ./data)")
    ap.add_argument("--reports-dir", type=Path, help="thư mục báo cáo (mặc định ./reports)")
    ap.add_argument("--year", type=int, help="năm cho câu hỏi serving")
    ap.add_argument("--month", type=int, choices=range(1, 13), metavar="{1..12}", help="tháng cho câu hỏi serving")
    ap.add_argument("--top", type=int, help="số tỉnh trả về ở câu hỏi serving")
    ap.add_argument("--threads", type=int, help="số luồng Spark local[N]")
    a = ap.parse_args()

    # đặt biến môi trường trước khi import config (config đọc lúc import)
    if a.data_dir:
        os.environ["WEATHER_DATA_DIR"] = str(a.data_dir.resolve())
    if a.reports_dir:
        os.environ["WEATHER_REPORTS_DIR"] = str(a.reports_dir.resolve())
    if a.threads:
        os.environ["SPARK_THREADS"] = str(a.threads)
    os.environ["PYTHONUTF8"] = "1"
    sys.path.insert(0, str(ROOT))
    from pipeline import config as C

    selected = [s for s in STEPS if (not a.only or s[0] in a.only)
                and not (a.skip_ingest and s[0] in ("ingest", "daily"))]
    if a.check:
        selected = [s for s in STEPS if s[0] in ("clean", "storage")]
    need_spark = any(s[3] for s in selected)
    need_data = not any(s[0] == "ingest" for s in selected)

    print(f"Thư mục dữ liệu: {show(C.DATA)}   báo cáo: {show(C.REPORTS)}")
    checks, env, snap = preflight(need_spark, need_data)
    print_checks(checks)
    if not all(ok for _, _, ok, _ in checks):
        print("Môi trường hoặc dữ liệu chưa đạt, dừng (mã 2). Xem mục 'Lỗi thường gặp' trong README.", file=sys.stderr)
        sys.exit(2)
    if a.check:
        print("Môi trường OK.")
        return
    if not selected:
        print("Không có bước nào để chạy.", file=sys.stderr)
        sys.exit(2)

    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    run_dir = C.LOG_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    serving_args = []
    for flag, val in (("--year", a.year), ("--month", a.month), ("--top", a.top)):
        if val is not None:
            serving_args += [flag, str(val)]
    run = {
        "run_id": run_id,
        "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "commit": git_commit(),
        "config": {"steps": [s[0] for s in selected], "data_dir": show(C.DATA), "reports_dir": show(C.REPORTS),
                   "spark_threads": int(os.environ.get("SPARK_THREADS", 8)),
                   "spark_driver_memory": os.environ.get("SPARK_DRIVER_MEMORY", "8g"),
                   "serving_args": serving_args},
        "env": env,
        "input": snap,
        "steps": [],
    }
    print(f"run_id = {run_id}")

    legacy_path = C.RESULTS_DIR / "pipeline_run.json"
    legacy_path.parent.mkdir(parents=True, exist_ok=True)
    legacy = json.loads(legacy_path.read_text(encoding="utf-8")) if legacy_path.exists() else {"steps": {}}
    child_env = os.environ.copy()
    t_run = time.time()
    status, exit_code = "SUCCESS", 0
    try:
        for key, title, args, _ in selected:
            print(f"\n=== [{key}] {title} ===", flush=True)
            cmd = [sys.executable, *args] + (serving_args if key == "storage" else [])
            t0 = time.time()
            code, tail = run_step(cmd, child_env, run_dir / f"{key}.log")
            elapsed = round(time.time() - t0, 1)
            rec = {"step": key, "status": "SUCCESS" if code == 0 else "FAILED", "exit_code": code,
                   "elapsed_s": elapsed, "log": show(run_dir / f"{key}.log")}
            if code == 0:
                rec["metrics"] = step_metrics(key, t0)
            else:
                rec["error"] = last_error(tail)
            run["steps"].append(rec)
            legacy["steps"][key] = {"title": title, "status": "ok" if code == 0 else "failed", "elapsed_s": elapsed,
                                    "finished_at": datetime.now().isoformat(timespec="seconds"), "run_id": run_id}
            legacy_path.write_text(json.dumps(legacy, indent=2, ensure_ascii=False), encoding="utf-8")
            if code != 0:
                status, exit_code = "FAILED", code
                print(f"Bước {key} thất bại (mã {code}): {rec['error']}", file=sys.stderr)
                break
            print(f"--> {key} xong sau {elapsed}s")
    except KeyboardInterrupt:
        status, exit_code = "INTERRUPTED", 130
    done = {r["step"] for r in run["steps"]}
    for key, *_ in selected:
        if key not in done:
            run["steps"].append({"step": key, "status": "SKIPPED"})
    run.update(status=status, exit_code=exit_code, elapsed_s=round(time.time() - t_run, 1),
               finished_at=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    (run_dir / "run.json").write_text(json.dumps(run, indent=2, ensure_ascii=False), encoding="utf-8")
    with (C.LOG_DIR / "runs.jsonl").open("a", encoding="utf-8") as f:
        f.write(json.dumps(run, ensure_ascii=False) + "\n")

    print(f"\nrun_id {run_id}: {status} sau {run['elapsed_s']}s, log ở {show(run_dir)}")
    if status == "SUCCESS" and any(s[0] == "storage" for s in selected):
        print("Mở web demo:  python web/app.py  rồi vào http://127.0.0.1:7890")
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
