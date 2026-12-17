"""T01-T06 trên fixture nhỏ, chạy run_pipeline.py thật trong thư mục tạm (mất vài phút)

Chạy riêng: python -m pytest tests/test_e2e.py -q
Bỏ qua khi muốn chạy nhanh: python -m pytest -q -m "not e2e"
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

import run_t01_t06


@pytest.mark.e2e
def test_t01_to_t06_pass(tmp_path):
    rows = run_t01_t06.fixture_tests(tmp_path)
    failed = [(r["test_id"], r["actual"]) for r in rows if r["status"] != "PASS"]
    assert not failed, failed
