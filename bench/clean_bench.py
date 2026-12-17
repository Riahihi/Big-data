"""Đồ án 4: đo bước clean.py nhiều lần trong cùng điều kiện

Không sửa code pipeline. Script chạy `python pipeline/clean.py` của repo được chỉ định,
bật Spark event log qua PYSPARK_SUBMIT_ARGS rồi đọc log để lấy số liệu chạy thật:
số job/stage/task, tổng executor run time, shuffle read/write, spill, task max/median,
và số stage có toán tử Window (dấu hiệu chuỗi nội suy bị tính lại).

    python bench/clean_bench.py --label baseline --repo ../Big-data-cp4-base --run 1
    python bench/clean_bench.py --label after --repo . --run 1

Mỗi lần chạy ghi 1 dòng vào reports/benchmark.csv của repo hiện tại.
"""
import argparse
import csv
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent

FIELDS = ["exp_id", "label", "commit", "run", "wall_s", "clean_elapsed_s", "spark_threads", "driver_memory",
          "shuffle_partitions", "n_jobs", "n_stages", "n_tasks", "executor_run_s", "window_stages",
          "window_executor_run_s", "shuffle_read_mb", "shuffle_write_mb", "spill_mb", "max_stage_s",
          "max_task_s", "median_task_s", "rows_out", "load_avg_start", "load_avg_end", "started_at"]


def git_commit(repo):
    out = subprocess.run(["git", "-C", str(repo), "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
    return out.stdout.strip() or "unknown"


def scope_names(stage_info):
    """Tên các operator (scope) trong 1 stage, vd Window, Exchange, Scan json"""
    names = set()
    for rdd in stage_info.get("RDD Info", []):
        scope = rdd.get("Scope")
        if scope:
            try:
                names.add(json.loads(scope).get("name", ""))
            except ValueError:
                pass
    return names


def event_files(logdir):
    """Spark 4 ghi event log dạng thư mục eventlog_v2_*/events_<n>_*; ghép các phần theo thứ tự"""
    files = sorted(logdir.rglob("events_*"), key=lambda p: int(p.name.split("_")[1]))
    if not files:
        files = [p for p in logdir.iterdir() if p.is_file() and p.name != "plan_summary.txt"]
    if not files:
        raise SystemExit(f"không thấy event log trong {logdir}")
    return files


def parse_event_log(paths):
    """Tổng hợp metric từ Spark event log (mỗi dòng 1 event JSON)"""
    jobs, tasks, stages, sql, stage_exec = 0, [], {}, [], {}
    lines = (line for path in paths for line in open(path, encoding="utf-8"))
    for line in lines:
        e = json.loads(line)
        ev = e.get("Event", "")
        if ev == "SparkListenerJobStart":
            jobs += 1
            ex = (e.get("Properties") or {}).get("spark.sql.execution.id")
            for sid in e.get("Stage IDs", []):
                stage_exec[sid] = ex
        elif ev == "SparkListenerTaskEnd":
            m = e.get("Task Metrics") or {}
            info = e["Task Info"]
            sr = m.get("Shuffle Read Metrics", {})
            tasks.append({
                "stage": e["Stage ID"],
                "dur_ms": info["Finish Time"] - info["Launch Time"],
                "run_ms": m.get("Executor Run Time", 0),
                "shuffle_read": sr.get("Remote Bytes Read", 0) + sr.get("Local Bytes Read", 0),
                "shuffle_write": m.get("Shuffle Write Metrics", {}).get("Shuffle Bytes Written", 0),
                "spill": m.get("Memory Bytes Spilled", 0) + m.get("Disk Bytes Spilled", 0),
            })
        elif ev == "SparkListenerStageCompleted":
            s = e["Stage Info"]
            stages[s["Stage ID"]] = {
                "name": s.get("Stage Name", ""), "tasks": s.get("Number of Tasks", 0),
                "dur_ms": (s.get("Completion Time") or 0) - (s.get("Submission Time") or 0),
                "scopes": scope_names(s),
                "exec": stage_exec.get(s["Stage ID"]),
            }
        elif ev.endswith("SparkListenerSQLExecutionStart"):
            sql.append({"id": e.get("executionId"), "description": hide(e.get("description", "")),
                        "plan": hide(e.get("physicalPlanDescription", ""))})
    window_ids = {sid for sid, s in stages.items() if "Window" in s["scopes"]}
    durs = [t["dur_ms"] for t in tasks]
    return {
        "n_jobs": jobs,
        "n_stages": len(stages),
        "n_tasks": len(tasks),
        "executor_run_s": round(sum(t["run_ms"] for t in tasks) / 1000, 1),
        "window_stages": len(window_ids),
        "window_executor_run_s": round(sum(t["run_ms"] for t in tasks if t["stage"] in window_ids) / 1000, 1),
        "shuffle_read_mb": round(sum(t["shuffle_read"] for t in tasks) / 1e6, 1),
        "shuffle_write_mb": round(sum(t["shuffle_write"] for t in tasks) / 1e6, 1),
        "spill_mb": round(sum(t["spill"] for t in tasks) / 1e6, 1),
        "max_stage_s": round(max(s["dur_ms"] for s in stages.values()) / 1000, 1) if stages else 0,
        "max_task_s": round(max(durs) / 1000, 2) if durs else 0,
        "median_task_s": round(statistics.median(durs) / 1000, 3) if durs else 0,
    }, stages, sql


def hide(text):
    """Bỏ thư mục home và thư mục repo khỏi plan, call site"""
    for real, alias in ((HERE, "<repo>"), (Path.home(), "~")):
        text = text.replace(str(real), alias)
    return text


def plan_summary(stages, sql):
    """Bản tóm tắt dùng làm explain-before/after: các SQL execution, plan và stage có Window"""
    lines = []
    for q in sql:
        p = q["plan"]
        tags = [t for t in ("Window", "InMemoryTableScan", "InMemoryRelation", "Exchange", "BroadcastHashJoin",
                            "SortMergeJoin", "Generate explode") if t in p]
        lines.append(f"## SQL execution {q['id']}: {q['description'][:90]}")
        lines.append(f"   operators: {', '.join(tags) or '-'}  |  Window xuất hiện {len(re.findall(r'[+-] Window [(]', p))} lần, InMemoryTableScan {len(re.findall(r'[+-] InMemoryTableScan [(]', p))} lần")
    lines.append("")
    lines.append("## Thời gian stage theo từng SQL execution (action)")
    for q in sql:
        own = [st for st in stages.values() if str(st["exec"]) == str(q["id"])]
        win = [st for st in own if "Window" in st["scopes"]]
        lines.append(f"   execution {q['id']} {q['description'][:40]:40s} tất cả stage {sum(st['dur_ms'] for st in own) / 1000:6.1f}s"
                     f" | {len(win)} stage Window {sum(st['dur_ms'] for st in win) / 1000:6.1f}s")
    lines.append("")
    lines.append("## Stage có toán tử Window (đã chạy thật)")
    for sid, s in sorted(stages.items()):
        if "Window" in s["scopes"]:
            lines.append(f"   stage {sid} (execution {s['exec']}): {s['tasks']} tasks, {s['dur_ms'] / 1000:.1f}s, {s['name'][:60]}")
    lines.append("")
    # plan đầy đủ của lần ghi Parquet hourly (action chính) để đọc chi tiết
    writes = [q for q in sql if "parquet" in q["description"].lower() or "Execute InsertIntoHadoopFsRelationCommand" in q["plan"]]
    if writes:
        lines.append("## Physical plan của lệnh ghi Parquet đầu tiên")
        lines.append(writes[0]["plan"])
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True, help="baseline hoặc after")
    ap.add_argument("--exp", default="E01")
    ap.add_argument("--repo", default=str(HERE), help="repo có pipeline/clean.py cần đo")
    ap.add_argument("--run", type=int, required=True)
    ap.add_argument("--threads", default="8")
    ap.add_argument("--out", default=str(HERE / "reports" / "benchmark.csv"))
    ap.add_argument("--logdir", default=f"/dev/shm/{os.environ.get('USER', 'user')}_cp4_eventlog")
    a = ap.parse_args()

    repo = Path(a.repo).resolve()
    logdir = Path(a.logdir) / f"{a.label}_run{a.run}"
    logdir.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(logdir)
    logdir.mkdir(parents=True)

    env = os.environ.copy()
    env["SPARK_THREADS"] = a.threads
    env["PYSPARK_SUBMIT_ARGS"] = (f"--conf spark.eventLog.enabled=true --conf spark.eventLog.dir=file://{logdir} "
                                  "--conf spark.eventLog.compress=false pyspark-shell")
    load_start = os.getloadavg()[0]
    started = datetime.now().isoformat(timespec="seconds")
    t0 = time.perf_counter()
    proc = subprocess.run([sys.executable, "pipeline/clean.py"], cwd=repo, env=env,
                          stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    wall = time.perf_counter() - t0
    load_end = os.getloadavg()[0]
    if proc.returncode != 0:
        print(proc.stderr[-3000:])
        raise SystemExit(f"clean.py lỗi (mã {proc.returncode})")

    metrics, stages, sql = parse_event_log(event_files(logdir))
    stats = json.loads((repo / "data" / "results" / "clean_stats.json").read_text(encoding="utf-8"))
    row = {
        "exp_id": a.exp, "label": a.label, "commit": git_commit(repo), "run": a.run,
        "wall_s": round(wall, 1), "clean_elapsed_s": stats.get("elapsed_s"),
        "spark_threads": a.threads, "driver_memory": "8g", "shuffle_partitions": int(a.threads) * 4,
        **metrics, "rows_out": stats.get("clean_rows"),
        "load_avg_start": round(load_start, 1), "load_avg_end": round(load_end, 1), "started_at": started,
    }
    out = Path(a.out)
    new = not out.exists()
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        if new:
            w.writeheader()
        w.writerow(row)
    (logdir / "plan_summary.txt").write_text(plan_summary(stages, sql), encoding="utf-8")
    print(json.dumps(row, ensure_ascii=False))


if __name__ == "__main__":
    main()
