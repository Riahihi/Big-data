"""Ghi bảng vào thư mục tạm, kiểm tra xong mới đổi tên sang thư mục thật

Spark ghi Parquet không theo kiểu giao dịch: job chết giữa chừng thì thư mục đích bị ghi dở.
Nên Silver, rejects và Gold được ghi vào <tên>.staging, đọc lại kiểm tra, đạt mới đổi tên.
Lỗi xảy ra trước bước đổi tên thì bảng cũ còn nguyên. Không đặt tên bắt đầu bằng "_" hay "."
vì Spark coi đó là file ẩn và bỏ qua khi đọc.
"""
import shutil
from pathlib import Path


def _old(final: Path) -> Path:
    return final.parent / f"{final.name}.old"


def staging(final: Path) -> Path:
    old = _old(final)
    if old.exists() and not final.exists():
        old.rename(final)  # lần trước dừng đúng lúc giữa 2 lần đổi tên
    tmp = final.parent / f"{final.name}.staging"
    if tmp.exists():
        shutil.rmtree(tmp)  # còn sót từ lần chạy lỗi trước
    tmp.parent.mkdir(parents=True, exist_ok=True)
    return tmp


def publish(tmp: Path, final: Path):
    old = _old(final)
    if old.exists():
        shutil.rmtree(old)
    if final.exists():
        final.rename(old)
    tmp.rename(final)
    if old.exists():
        shutil.rmtree(old)


def discard(tmp: Path):
    if tmp.exists():
        shutil.rmtree(tmp, ignore_errors=True)
