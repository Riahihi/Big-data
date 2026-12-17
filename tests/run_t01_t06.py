"""Kiểm thử tích hợp T01-T06 (đồ án 6)

    python tests/run_t01_t06.py            # fixture nhỏ trong thư mục tạm, ghi reports/cp6/test-results.csv
    python tests/run_t01_t06.py --keep     # giữ lại thư mục tạm để mở ra xem
    python tests/run_t01_t06.py --full     # chạy F01-F04 trên dữ liệu thật trong data/ (không chèn lỗi)

Mỗi lần chạy pipeline là một tiến trình con `python run_pipeline.py ...` giống hệt lệnh người dùng gõ,
nên kiểm được cả mã thoát, log và run_id. Output đọc lại bằng pyarrow/pandas (không qua Spark) rồi so
với kết quả tính tay bằng tests/mini_oracle.py. Test lỗi (T05) chỉ làm trên bản sao trong thư mục tạm.
"""
import argparse
import csv
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))

import pandas as pd
import pyarrow.parquet as pq

import mini_oracle
from run_pipeline import redact

FIXTURE = HERE / "fixtures" / "mini"
E2E_STEPS = ["clean", "analysis", "storage"]
SERVING = ["--year", "2020", "--month", "10", "--top", "3"]
OWNER = "Đậu Hà Văn"
GOLD_KEY = ["location_id", "year", "month"]
GOLD_INT = ["n_hours", "temp_sum_tenths", "precip_tenths", "rain_days", "hot_days", "n_days", "n_complete_days"]
GOLD_FLOAT = ["avg_temp_c", "min_temp_c", "max_temp_c", "total_precip_mm", "max_daily_precip_mm"]
SILVER_VALUES = mini_oracle.VARS


def rel(p):
    try:
        return Path(p).resolve().relative_to(ROOT).as_posix()
    except ValueError:
        return Path(p).name


# ---------- chạy pipeline như người dùng ----------
class Runner:
    def __init__(self, data, reports, evidence, threads=4):
        self.data, self.reports, self.evidence, self.threads = data, reports, evidence, threads
        self.sandbox = str(data.parent)

    def hide(self, text):
        return redact(text.replace(self.sandbox, "<sandbox>").replace(self.sandbox.replace("\\", "/"), "<sandbox>"))

    def call(self, label, args, script="run_pipeline.py", timeout=3600):
        if script == "run_pipeline.py":
            args = ["--data-dir", str(self.data), "--reports-dir", str(self.reports), "--threads", str(self.threads), *args]
        env = os.environ.copy()
        env.update(WEATHER_DATA_DIR=str(self.data), WEATHER_REPORTS_DIR=str(self.reports), PYTHONUTF8="1",
                   SPARK_THREADS=str(self.threads))
        cmd = [sys.executable, str(ROOT / script), *args]
        t0 = time.time()
        p = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=timeout)
        elapsed = round(time.time() - t0, 1)
        out = p.stdout + ("\n[stderr]\n" + p.stderr if p.stderr.strip() else "")
        m = re.search(r"run_id = (\S+)", out)
        shown = self.hide("python " + " ".join([script, *args]))
        lines = out.splitlines()
        body = "\n".join(lines if len(lines) <= 200 else lines[:40] + ["..."] + lines[-150:])
        log = self.evidence / f"{label}.log"
        log.write_text(self.hide(f"$ {shown}\nexit_code={p.returncode}\nelapsed_s={elapsed}\n"
                                 f"run_id={m.group(1) if m else '-'}\n\n{body}\n"), encoding="utf-8")
        return {"code": p.returncode, "run_id": m.group(1) if m else None, "out": out, "log": log,
                "elapsed": elapsed, "cmd": shown}

    def e2e(self, label, extra=()):
        return self.call(label, ["--skip-ingest", "--only", *E2E_STEPS, *SERVING, *extra])


# ---------- đọc output (pyarrow/pandas, không dùng Spark) ----------
def local_ts(s):
    s = pd.to_datetime(s)
    if s.dt.tz is None:
        s = s.dt.tz_localize("UTC")
    return s.dt.tz_convert("Asia/Ho_Chi_Minh").dt.tz_localize(None)


def load_silver(data):
    df = pq.read_table(data / "clean" / "hourly").to_pandas()
    df["location_id"] = df["location_id"].astype(str)
    df["ts"] = local_ts(df["ts"])
    return df.sort_values(["location_id", "ts"]).reset_index(drop=True)


def load_gold(data):
    g = pq.read_table(data / "gold" / "monthly_climate").to_pandas()
    return g.sort_values(GOLD_KEY).reset_index(drop=True)


def frame_hash(df):
    df = df[sorted(df.columns)]
    return hashlib.sha256(pd.util.hash_pandas_object(df, index=False).values.tobytes()).hexdigest()[:16]


def file_hash(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()[:16] if p.exists() else None


def fingerprint(data, reports):
    out = {}
    if (data / "clean" / "hourly").exists():
        s = load_silver(data)
        out.update(silver_rows=len(s), silver_keys=int(len(s[["location_id", "ts"]].drop_duplicates())),
                   silver_hash=frame_hash(s.drop(columns=["location_id"]).assign(loc=s["location_id"])))
    if (data / "clean" / "rejects").exists():
        r = pq.read_table(data / "clean" / "rejects", columns=["location_id", "ts", "reject_reason"]).to_pandas()
        r["ts"] = local_ts(r["ts"])
        out.update(rejects_rows=len(r), rejects_hash=frame_hash(r.sort_values(["location_id", "ts"])))
    if (data / "gold" / "monthly_climate").exists():
        g = load_gold(data)
        out.update(gold_rows=len(g), gold_hash=frame_hash(g))
    for name in ("q1_monthly_temp_full", "q2_monthly_precip_full", "q1_climatology_full"):
        t = data / "results" / name
        if t.exists():
            df = pq.read_table(t).to_pandas()
            key = [c for c in ("location_id", "year", "month") if c in df.columns]
            out[f"{name}_hash"] = frame_hash(df.sort_values(key).reset_index(drop=True))
    sv = reports / "cp5" / "serving.json"
    out["serving_json"] = file_hash(sv)  # file có bị ghi lại không
    if sv.exists():  # kết quả có giống không (bỏ generated_at)
        rows = json.loads(sv.read_text(encoding="utf-8"))["rows"]
        out["serving_rows"] = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()[:16]
    leftovers = [p.name for p in data.rglob("*.staging")] + [p.name for p in data.rglob("*.old")]
    out["staging_leftovers"] = sorted(set(leftovers))
    return out


def tenths_sum(values):
    return sum(mini_oracle.tenths(float(v)) for v in values if pd.notna(v))


# ---------- so với oracle ----------
def compare_silver(silver, oracle):
    o = pd.DataFrame(oracle["silver"])
    o = o.sort_values(["location_id", "ts"]).reset_index(drop=True)
    if len(o) != len(silver) or not (o["location_id"].values == silver["location_id"].values).all() \
            or not (o["ts"].values == silver["ts"].values).all():
        return {"rows": len(silver), "key_mismatch": True, "cells_diff": None}
    diff = 0
    for v in SILVER_VALUES:
        a, b = silver[v].astype(float), o[v].astype(float)
        both_null = a.isna() & b.isna()
        close = (a - b).abs() <= 1e-9
        diff += int((~(both_null | close)).sum())
    for v in ("is_missing_row", "temp_imputed"):
        diff += int((silver[v].astype(bool).values != o[v].astype(bool).values).sum())
    return {"rows": len(silver), "key_mismatch": False, "cells_diff": diff}


def compare_gold(gold, oracle):
    o = pd.DataFrame(oracle["gold"]).sort_values(GOLD_KEY).reset_index(drop=True)
    if len(o) != len(gold) or not (o[GOLD_KEY].values == gold[GOLD_KEY].values).all():
        return {"rows": len(gold), "key_mismatch": True, "cells_diff": None}
    diff = 0
    for c in GOLD_INT:
        diff += int((gold[c].astype("int64").values != o[c].astype("int64").values).sum())
    for c in GOLD_FLOAT:
        diff += int(((gold[c].astype(float) - o[c].astype(float)).abs() > 1e-9).sum())
    diff += int((gold["is_complete_month"].astype(bool).values != o["is_complete_month"].astype(bool).values).sum())
    return {"rows": len(gold), "key_mismatch": False, "cells_diff": diff}


def row(test_id, name, expected, actual, passed, evidence, blocked=False):
    return {"test_id": test_id, "name": name, "expected": expected, "actual": actual,
            "status": "BLOCKED" if blocked else ("PASS" if passed else "FAIL"),
            "evidence": "; ".join(rel(e) for e in evidence), "owner": OWNER}


def last_run_record(data):
    p = data / "logs" / "runs.jsonl"
    lines = [l for l in p.read_text(encoding="utf-8").splitlines() if l.strip()] if p.exists() else []
    return json.loads(lines[-1]) if lines else None


# ---------- T01-T06 trên fixture ----------
def fixture_tests(out_dir, keep=False, threads=4):
    evidence = out_dir / "e2e"
    if evidence.exists():
        shutil.rmtree(evidence)
    evidence.mkdir(parents=True)
    sandbox = Path(tempfile.mkdtemp(prefix="cp6_sandbox_"))
    data, reports = sandbox / "data", sandbox / "reports"
    shutil.copytree(FIXTURE / "raw", data / "raw")
    shutil.copy2(FIXTURE / "manifest.jsonl", data / "manifest.jsonl")
    expected = json.loads((FIXTURE / "expected.json").read_text(encoding="utf-8"))
    oracle = mini_oracle.run(data)
    rn = Runner(data, reports, evidence, threads)
    results, facts = [], {"sandbox": "<sandbox> = thư mục tạm, xóa sau khi chạy", "started_at":
                          datetime.now(timezone.utc).isoformat(timespec="seconds")}
    print(f"sandbox: {sandbox}")
    try:
        oracle_ok = json.loads(json.dumps(mini_oracle.expected_view(oracle), default=str)) == expected
        facts["oracle_matches_expected_json"] = oracle_ok

        # T01 happy path
        print("T01 run1 ...", flush=True)
        r1 = rn.e2e("t01_run1")
        ok1 = r1["code"] == 0
        if ok1:
            silver, gold = load_silver(data), load_gold(data)
            serving = json.loads((reports / "cp5" / "serving.json").read_text(encoding="utf-8"))
            quality = json.loads((reports / "cp5" / "quality.json").read_text(encoding="utf-8"))
            stats = json.loads((data / "results" / "clean_stats.json").read_text(encoding="utf-8"))
            run_rec = last_run_record(data)
            (evidence / "t01_run_record.json").write_text(rn.hide(json.dumps(run_rec, indent=1, ensure_ascii=False)),
                                                          encoding="utf-8")
            (evidence / "t01_serving.json").write_text(json.dumps(serving, indent=1, ensure_ascii=False),
                                                       encoding="utf-8")
            (evidence / "t01_quality.json").write_text(json.dumps(quality, indent=1, ensure_ascii=False, default=str),
                                                       encoding="utf-8")
            cg = compare_gold(gold, oracle)
            served = [(x["location_id"], float(x["total_precip_mm"])) for x in serving["rows"]]
            want = [(x["location_id"], x["total_precip_mm"]) for x in expected["serving"]["rows"]]
            fp1 = fingerprint(data, reports)
            facts.update(run1=fp1, gold_vs_oracle=cg)
            results.append(row(
                "T01", "Happy path: fixture -> Silver -> Gold -> serving",
                f"exit 0; Gold {expected['gold_rows']} dòng khớp oracle từng ô; serving 10/2020 top 3 = "
                + ", ".join(f"{a} {b}" for a, b in want),
                f"exit {r1['code']}, run_id {r1['run_id']}; Gold {cg['rows']} dòng, lệch {cg['cells_diff']} ô; "
                f"serving = " + ", ".join(f"{a} {b}" for a, b in served),
                oracle_ok and cg["cells_diff"] == 0 and served == want and run_rec and run_rec["status"] == "SUCCESS",
                [r1["log"], evidence / "t01_serving.json", evidence / "t01_run_record.json"]))

            # T02 data quality
            cs = compare_silver(silver, oracle)
            rj = pq.read_table(data / "clean" / "rejects", columns=["location_id", "ts", "reject_reason"]).to_pandas()
            rj["ts"] = local_ts(rj["ts"])
            got_rejects = [{"location_id": str(a), "ts": b.isoformat(timespec="minutes"), "reject_reason": c}
                           for a, b, c in rj.itertuples(index=False)]
            nulls = {v: int(silver[v].isna().sum()) for v in expected["null_after_clean"]}
            actual_q = {"rejects": got_rejects, "missing_rows": stats["missing_rows"],
                        "out_of_range_total": stats["out_of_range_total"], "rows_imputed": stats["rows_imputed"],
                        "null_after_clean": nulls}
            want_q = {k: expected[k] for k in ("rejects", "missing_rows", "out_of_range_total", "rows_imputed",
                                               "null_after_clean")}
            facts.update(silver_vs_oracle=cs, quality_actual=actual_q)
            shutil.copy2(data / "results" / "clean_stats.json", evidence / "t02_clean_stats.json")
            rj_text = "; ".join(f"{x['reject_reason']} {x['location_id']} {x['ts']}" for x in got_rejects) or "không có"
            results.append(row(
                "T02", "Data quality: trùng, thiếu giờ, ngoài ngưỡng, null",
                f"1 reject duplicate_key ({expected['rejects'][0]['location_id']} {expected['rejects'][0]['ts']}); "
                f"{expected['missing_rows']} giờ thiếu được bù lưới; {expected['out_of_range_total']} giá trị ngoài "
                f"ngưỡng -> null; {expected['rows_imputed']} dòng nội suy; nhiệt độ null "
                f"{expected['null_after_clean']['temperature_2m']} (khoảng trống 5h > 3h); mưa null "
                f"{expected['null_after_clean']['precipitation']}; Silver khớp oracle từng ô",
                f"{len(got_rejects)} reject ({rj_text}); {stats['missing_rows']} giờ thiếu; "
                f"{stats['out_of_range_total']} ngoài ngưỡng; {stats['rows_imputed']} dòng nội suy; nhiệt độ null "
                f"{nulls['temperature_2m']}; mưa null {nulls['precipitation']}; Silver {cs['rows']} dòng, lệch "
                f"{cs['cells_diff']} ô so với oracle",
                actual_q == want_q and cs["cells_diff"] == 0,
                [r1["log"], evidence / "t02_clean_stats.json"]))

            # T03 reconciliation
            precip_silver = tenths_sum(silver.loc[silver["precip_date"].map(pd.Timestamp) >=
                                                  pd.Timestamp(silver["date"].min()), "precipitation"])
            temp_silver = tenths_sum(silver["temperature_2m"])
            rec = {"input": stats["raw_rows"], "accepted": stats["accepted_rows"], "rejected": len(got_rejects),
                   "silver": len(silver), "filled": int(silver["is_missing_row"].sum()),
                   "precip_silver": precip_silver, "precip_gold": int(gold["precip_tenths"].sum()),
                   "temp_silver": temp_silver, "temp_gold": int(gold["temp_sum_tenths"].sum()),
                   "serving_vs_gold": all(abs(float(gold.loc[(gold.location_id == a) & (gold.year == 2020) &
                                                             (gold.month == 10), "total_precip_mm"].iloc[0]) - b) < 1e-9
                                          for a, b in served),
                   "quality_gate": f"{sum(v['passed'] for v in quality.values() if isinstance(v, dict))}/"
                                   f"{sum(isinstance(v, dict) for v in quality.values())}"}
            facts["reconciliation"] = rec
            ok3 = (rec["input"] == rec["accepted"] + rec["rejected"] == expected["raw_rows"]
                   and rec["silver"] == rec["accepted"] + rec["filled"] == expected["silver_rows"]
                   and rec["precip_silver"] == rec["precip_gold"] == expected["silver_precip_tenths"]
                   and rec["temp_silver"] == rec["temp_gold"] == expected["silver_temp_sum_tenths"]
                   and rec["serving_vs_gold"] and quality["all_passed"])
            results.append(row(
                "T03", "Reconciliation giữa các tầng",
                f"input {expected['raw_rows']} = accepted {expected['accepted_rows']} + rejected 1; Silver "
                f"{expected['silver_rows']} = accepted + 7 giờ bù; Σmưa Silver = Σmưa Gold = "
                f"{expected['silver_precip_tenths']} (0,1 mm); Σnhiệt Silver = Gold; serving = Gold; quality gate 9/9",
                f"input {rec['input']} = {rec['accepted']} + {rec['rejected']}; Silver {rec['silver']} = "
                f"{rec['accepted']} + {rec['filled']}; Σmưa {rec['precip_silver']} / {rec['precip_gold']}; "
                f"Σnhiệt {rec['temp_silver']} / {rec['temp_gold']}; serving = Gold: {rec['serving_vs_gold']}; "
                f"quality gate {rec['quality_gate']}",
                ok3, [evidence / "t01_quality.json", evidence / "t02_clean_stats.json"]))

            # T04 rerun
            print("T04 run2 ...", flush=True)
            r2 = rn.e2e("t04_run2")
            fp2 = fingerprint(data, reports)
            facts["run2"] = fp2
            same = {k: fp1[k] == fp2[k] for k in ("silver_rows", "silver_hash", "rejects_rows", "rejects_hash",
                                                  "gold_rows", "gold_hash", "q1_monthly_temp_full_hash",
                                                  "q2_monthly_precip_full_hash", "q1_climatology_full_hash")}
            results.append(row(
                "T04", "Rerun cùng snapshot",
                "exit 0; Silver, rejects, Gold, bảng câu 1/câu 2 giống run1 (hash theo khóa và giá trị); "
                "Silver rows = số khóa (không nhân đôi); run_id khác run1",
                f"exit {r2['code']}, run_id {r2['run_id']}; Silver {fp2.get('silver_rows')} dòng / "
                f"{fp2.get('silver_keys')} khóa; giống run1: {sum(same.values())}/{len(same)} mục "
                f"(Silver {fp2.get('silver_hash')}, Gold {fp2.get('gold_hash')})",
                r2["code"] == 0 and all(same.values()) and fp2["silver_rows"] == fp2["silver_keys"]
                and r2["run_id"] != r1["run_id"],
                [r2["log"], evidence / "fingerprints.json"]))

            # T05 lỗi (chỉ trong sandbox)
            print("T05 fault ...", flush=True)
            base = fingerprint(data, reports)
            sub = []
            moved = data / "raw_moved"
            (data / "raw").rename(moved)
            a = rn.e2e("t05a_missing_input")
            moved.rename(data / "raw")
            fa = fingerprint(data, reports)
            sub.append(("a thiếu input", a, a["code"] != 0 and "thiếu 3/3 file" in a["out"] and fa == base))

            target = data / "raw" / "HNI" / "HNI_2020.json.gz"
            backup = target.read_bytes()
            payload = json.loads(gzip.decompress(backup))
            payload["hourly"]["temperature_2m"][0] += 0.1  # sửa 1 giá trị, file vẫn đọc được nhưng sai sha256
            target.write_bytes(gzip.compress(json.dumps(payload).encode(), mtime=0))
            b = rn.call("t05b_corrupt_bronze", [], script="pipeline/clean.py")
            target.write_bytes(backup)
            fb = fingerprint(data, reports)
            sub.append(("b Bronze bị sửa", b, b["code"] != 0 and "sai sha256" in b["out"] and fb == base))

            c = rn.call("t05c_bad_config", ["--only", "storage", "--year", "2019", "--month", "10"])
            fc = fingerprint(data, reports)
            sub.append(("c cấu hình sai năm", c, c["code"] != 0 and "không có năm 2019" in c["out"] and fc == base))

            part = data / "clean" / "hourly" / "location_id=DNG"
            shutil.move(str(part), str(sandbox / "silver_DNG_backup"))
            d = rn.call("t05d_broken_silver", ["--only", "storage", *SERVING])
            fd = fingerprint(data, reports)
            sub.append(("d Silver mất 1 partition", d, d["code"] != 0 and "Quality gate FAIL" in d["out"]
                        and fd["gold_hash"] == base["gold_hash"] and fd["serving_json"] == base["serving_json"]
                        and not fd["staging_leftovers"]))
            facts["t05"] = {name: {"exit": x["code"], "passed": ok} for name, x, ok in sub}
            results.append(row(
                "T05", "Lỗi: thiếu input, Bronze bị sửa, cấu hình sai, Silver hỏng",
                "mỗi trường hợp: mã thoát khác 0, log nêu rõ lỗi, Silver/Gold/serving.json cũ giữ nguyên, "
                "không còn thư mục .staging",
                "; ".join(f"{name}: exit {x['code']} {'PASS' if ok else 'FAIL'}" for name, x, ok in sub),
                all(ok for _, _, ok in sub), [x["log"] for _, x, _ in sub]))

            # T06 phục hồi
            print("T06 recover ...", flush=True)
            shutil.rmtree(data / "raw")
            shutil.copytree(FIXTURE / "raw", data / "raw")
            r6 = rn.e2e("t06_recover")
            fp6 = fingerprint(data, reports)
            facts["recover"] = fp6
            same6 = all(fp1[k] == fp6[k] for k in ("silver_hash", "rejects_hash", "gold_hash", "serving_rows"))
            results.append(row(
                "T06", "Phục hồi sau T05",
                "chép lại input từ fixture, chạy lại đúng lệnh T01: exit 0, Silver/rejects/Gold/serving giống run1",
                f"exit {r6['code']}, run_id {r6['run_id']}; giống run1: {same6}; "
                f"thư mục tạm còn sót: {fp6['staging_leftovers'] or 'không'}",
                r6["code"] == 0 and same6 and not fp6["staging_leftovers"], [r6["log"], evidence / "fingerprints.json"]))
        else:
            results.append(row("T01", "Happy path: fixture -> Silver -> Gold -> serving", "exit 0",
                               f"exit {r1['code']}", False, [r1["log"]]))
            for tid in ("T02", "T03", "T04", "T05", "T06"):
                results.append(row(tid, "", "", "run1 lỗi nên chưa chạy", False, [r1["log"]], blocked=True))
    finally:
        facts["finished_at"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        (evidence / "fingerprints.json").write_text(json.dumps(facts, indent=1, ensure_ascii=False, default=str),
                                                    encoding="utf-8")
        if keep:
            print(f"giữ thư mục tạm: {sandbox}")
        else:
            shutil.rmtree(sandbox, ignore_errors=True)
    return results


# ---------- F01-F04 trên dữ liệu thật ----------
def full_tests(out_dir, threads=8):
    from pipeline import config as C
    evidence = out_dir / "full"
    evidence.mkdir(parents=True, exist_ok=True)
    data, reports = C.DATA, C.REPORTS
    rn = Runner(data, reports, evidence, threads)
    results = []
    print("F01 run1 (dữ liệu thật) ...", flush=True)
    r1 = rn.call("f01_run1", ["--skip-ingest", "--only", *E2E_STEPS])
    if r1["code"] != 0:
        results.append(row("F01", "E2E trên dữ liệu thật", "exit 0", f"exit {r1['code']}", False, [r1["log"]]))
        return results
    q = json.loads((reports / "cp5" / "quality.json").read_text(encoding="utf-8"))
    sv = json.loads((reports / "cp5" / "serving.json").read_text(encoding="utf-8"))
    stats = json.loads((data / "results" / "clean_stats.json").read_text(encoding="utf-8"))
    rec = last_run_record(data)
    (evidence / "f01_run_record.json").write_text(rn.hide(json.dumps(rec, indent=1, ensure_ascii=False)), encoding="utf-8")
    for name in ("quality.json", "serving.json"):
        shutil.copy2(reports / "cp5" / name, evidence / f"f01_{name}")
    shutil.copy2(data / "results" / "clean_stats.json", evidence / "f01_clean_stats.json")
    fp1 = fingerprint(data, reports)
    top = ", ".join(f"{x['location_name']} {x['total_precip_mm']}" for x in sv["rows"])
    results.append(row(
        "F01", "E2E trên dữ liệu thật (34 tỉnh, 2016-2025)",
        "exit 0; snapshot 3d01598cff1f; Gold 4.080 dòng; serving 9/2024 top 5 có kết quả",
        f"exit 0, run_id {r1['run_id']}, {rec['elapsed_s']} s; snapshot {sv['snapshot_id']}; Gold {fp1['gold_rows']} "
        f"dòng; top 5: {top}",
        sv["snapshot_id"] == "3d01598cff1f" and fp1["gold_rows"] == 4080 and len(sv["rows"]) == 5,
        [r1["log"], evidence / "f01_run_record.json", evidence / "f01_serving.json"]))
    results.append(row(
        "F02", "Data quality trên dữ liệu thật",
        "dữ liệu gốc không trùng, không thiếu giờ, không ngoài ngưỡng: 0 reject, 0 giờ bù, 0 ngoài ngưỡng",
        f"{stats['rejected_rows']} reject; {stats['missing_rows']} giờ bù; {stats['out_of_range_total']} ngoài ngưỡng; "
        f"{stats['clean_rows']:,} dòng Silver",
        stats["rejected_rows"] == 0 and stats["missing_rows"] == 0 and stats["out_of_range_total"] == 0,
        [evidence / "f01_clean_stats.json"]))
    s1, g2 = q["S1_input_reconciliation"], q["G2_gold_kpi_vs_silver"]
    results.append(row(
        "F03", "Reconciliation trên dữ liệu thật",
        "input = accepted + rejected = số dòng manifest; Σ Gold = Σ Silver (giờ, nhiệt, mưa); quality gate 9/9",
        f"input {s1['input']:,} = {s1['accepted']:,} + {s1['rejected']}; Σmưa {g2['precip_tenths'][0]:,} / "
        f"{g2['precip_tenths'][1]:,}; Σnhiệt {g2['temp_sum_tenths'][0]:,} / {g2['temp_sum_tenths'][1]:,}; "
        f"quality gate {sum(v['passed'] for v in q.values() if isinstance(v, dict))}/9",
        q["all_passed"], [evidence / "f01_quality.json"]))
    print("F04 run2 (dữ liệu thật) ...", flush=True)
    r2 = rn.call("f04_run2", ["--skip-ingest", "--only", *E2E_STEPS])
    fp2 = fingerprint(data, reports)
    keys = ("silver_rows", "silver_hash", "rejects_rows", "gold_rows", "gold_hash", "q1_monthly_temp_full_hash",
            "q2_monthly_precip_full_hash", "q1_climatology_full_hash")
    same = {k: fp1.get(k) == fp2.get(k) for k in keys}
    (evidence / "fingerprints.json").write_text(json.dumps({"run1": fp1, "run2": fp2, "same": same}, indent=1),
                                                encoding="utf-8")
    results.append(row(
        "F04", "Rerun trên dữ liệu thật",
        "exit 0; Silver/rejects/Gold và bảng câu 1/câu 2 giống run1; Silver rows = số khóa",
        f"exit {r2['code']}, run_id {r2['run_id']}; Silver {fp2.get('silver_rows'):,} dòng / {fp2.get('silver_keys'):,} "
        f"khóa; giống run1 {sum(same.values())}/{len(same)} mục",
        r2["code"] == 0 and all(same.values()) and fp2.get("silver_rows") == fp2.get("silver_keys"),
        [r2["log"], evidence / "fingerprints.json"]))
    return results


def write_results(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["test_id", "name", "expected", "actual", "status", "evidence", "owner"])
        w.writeheader()
        w.writerows(rows)


def main():
    from pipeline import config as C
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--keep", action="store_true", help="không xóa thư mục tạm")
    ap.add_argument("--full", action="store_true", help="chạy F01-F04 trên data/ thật thay cho T01-T06")
    ap.add_argument("--out", type=Path, default=C.CP6_REPORTS, help="thư mục ghi kết quả (mặc định reports/cp6)")
    a = ap.parse_args()
    t0 = time.time()
    if a.full:
        rows = full_tests(a.out)
        path = a.out / "test-results-full.csv"
    else:
        rows = fixture_tests(a.out, keep=a.keep)
        path = a.out / "test-results.csv"
    write_results(rows, path)
    print()
    for r in rows:
        print(f"{r['test_id']:<4} {r['status']:<8} {r['actual']}")
    print(f"\n{sum(r['status'] == 'PASS' for r in rows)}/{len(rows)} PASS sau {time.time() - t0:.0f}s, ghi {rel(path)}")
    sys.exit(0 if all(r["status"] == "PASS" for r in rows) else 1)


if __name__ == "__main__":
    main()
