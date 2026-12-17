"""Lệnh chạy chính: mã thoát và log không lộ thông tin cá nhân (không cần Spark)

Chạy: python -m pytest tests/test_run_pipeline.py -q
"""
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import run_pipeline


def run(*args):
    return subprocess.run([sys.executable, str(ROOT / "run_pipeline.py"), *args], cwd=ROOT,
                          capture_output=True, text=True, encoding="utf-8", errors="replace")


def test_missing_data_dir_stops_with_code_2(tmp_path):
    p = run("--skip-ingest", "--only", "clean", "--data-dir", str(tmp_path / "data"))
    assert p.returncode == 2
    assert "manifest.jsonl" in p.stdout and "dừng (mã 2)" in p.stderr
    assert not (tmp_path / "data" / "logs").exists()      # chưa chạy bước nào thì không tạo run log


def test_bad_month_is_rejected_by_argparse():
    p = run("--only", "storage", "--month", "13")
    assert p.returncode == 2 and "--month" in p.stderr


def test_redact_hides_home_directory():
    home = str(Path.home())
    assert home not in run_pipeline.redact(f"đọc {home}/data/raw")
