"""Ghi qua thư mục tạm: lỗi trước khi đổi tên thì bảng cũ còn nguyên

Chạy: python -m pytest tests/test_publish.py -q
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.publish import discard, publish, staging


def table(path, text):
    path.mkdir(parents=True, exist_ok=True)
    (path / "part-0.parquet").write_text(text)


def test_publish_replaces_old_table(tmp_path):
    final = tmp_path / "gold"
    table(final, "v1")
    tmp = staging(final)
    table(tmp, "v2")
    publish(tmp, final)
    assert (final / "part-0.parquet").read_text() == "v2"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["gold"]


def test_failed_job_keeps_old_table(tmp_path):
    final = tmp_path / "gold"
    table(final, "v1")
    tmp = staging(final)
    table(tmp, "dở dang")
    discard(tmp)  # job lỗi, không gọi publish
    assert (final / "part-0.parquet").read_text() == "v1"
    assert not tmp.exists()


def test_leftover_staging_is_cleared_and_half_rename_is_recovered(tmp_path):
    final = tmp_path / "gold"
    table(tmp_path / "gold.old", "v1")      # máy tắt sau khi đổi gold -> gold.old
    table(tmp_path / "gold.staging", "rác")
    tmp = staging(final)
    assert (final / "part-0.parquet").read_text() == "v1"
    assert not tmp.exists()
