"""Fixture của T01-T06 không bị sửa và oracle vẫn ra đúng expected.json (không cần Spark)

Chạy: python -m pytest tests/test_mini_fixture.py -q
"""
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))

import mini_oracle
from pipeline import bronze
from pipeline import config as C

FIXTURE = HERE / "fixtures" / "mini"


def test_oracle_matches_expected_json():
    got = json.loads(json.dumps(mini_oracle.expected_view(mini_oracle.run(FIXTURE)), default=str))
    assert got == json.loads((FIXTURE / "expected.json").read_text(encoding="utf-8"))


def test_expected_numbers_follow_injected_defects():
    e = json.loads((FIXTURE / "expected.json").read_text(encoding="utf-8"))
    assert e["raw_rows"] == 8784 * 3 - 2 + 1 - 5          # HUE xóa 2 giờ + lặp 1 giờ, DNG xóa 5 giờ
    assert e["silver_rows"] == 8784 * 3 == e["accepted_rows"] + e["missing_rows"]
    assert e["rejects"] == [{"location_id": "HUE", "ts": "2020-03-01T10:00", "reject_reason": "duplicate_key"}]
    assert e["null_after_clean"]["temperature_2m"] == 5     # khoảng trống 5 giờ không nội suy
    assert e["serving"]["rows"][0] == {"location_id": "HUE", "total_precip_mm": 1282.9}  # = Gold dữ liệu đầy đủ


def test_fixture_matches_its_manifest(monkeypatch):
    monkeypatch.setattr(C, "DATA", FIXTURE)
    monkeypatch.setattr(C, "RAW_DIR", FIXTURE / "raw")
    monkeypatch.setattr(C, "MANIFEST", FIXTURE / "manifest.jsonl")
    b = bronze.verify_bronze()
    assert b["passed"] and b["files"] == 3 and b["rows_in_manifest"] == 26346


def test_bronze_reports_missing_changed_and_extra_files(tmp_path, monkeypatch):
    import shutil
    shutil.copytree(FIXTURE / "raw", tmp_path / "raw")
    shutil.copy2(FIXTURE / "manifest.jsonl", tmp_path / "manifest.jsonl")
    monkeypatch.setattr(C, "DATA", tmp_path)
    monkeypatch.setattr(C, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(C, "MANIFEST", tmp_path / "manifest.jsonl")
    (tmp_path / "raw" / "HNI" / "HNI_2020.json.gz").unlink()
    with (tmp_path / "raw" / "HUE" / "HUE_2020.json.gz").open("ab") as f:
        f.write(b"x")
    (tmp_path / "raw" / "HUE" / "HUE_2019.json.gz").write_bytes(b"")
    b = bronze.verify_bronze()
    assert not b["passed"]
    assert b["missing"] == ["raw/HNI/HNI_2020.json.gz"]
    assert b["sha256_mismatch"] == ["raw/HUE/HUE_2020.json.gz"]
    assert b["not_in_manifest"] == ["raw/HUE/HUE_2019.json.gz"]
