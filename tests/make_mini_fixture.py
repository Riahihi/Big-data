"""Tạo fixture nhỏ cho test tích hợp T01-T06: tests/fixtures/mini/

Lấy 3 file thật năm 2020 (HNI, HUE, DNG) trong data/raw rồi chèn lỗi có chủ đích:
  D1 HUE 2020-03-01 10:00 bị lặp 1 lần                    -> 1 dòng rejects (duplicate_key)
  D2 HUE 2020-06-15 03:00, 04:00 bị xóa                   -> 2 giờ thiếu, nhiệt độ được nội suy
  D3 DNG 2020-07-01 12:00 nhiệt độ = 99 °C                -> ngoài ngưỡng, gán null rồi nội suy
  D4 DNG 2020-07-20 15:00 lượng mưa = -1 mm               -> ngoài ngưỡng, gán null, không nội suy mưa
  D5 DNG 2020-08-10 00:00 -> 04:00 bị xóa (5 giờ)          -> khoảng trống > 3 giờ, nhiệt độ để null
  D6 HNI 2020-02-10 08:00 độ ẩm = null                    -> nội suy
  D7 HNI 2020-02-11 09:00 độ ẩm = 120 %                   -> ngoài ngưỡng, gán null rồi nội suy
  D8 HNI 2020-09-05 10:00 lượng mưa = null                -> ngày 05/09 thiếu 1 giờ mưa
Tháng 10/2020 giữ nguyên số liệu thật để so được với bảng Gold của dữ liệu đầy đủ.

Kết quả mong đợi tính bằng tests/mini_oracle.py (Python thuần) và ghi vào expected.json.

    python tests/make_mini_fixture.py
"""
import gzip
import hashlib
import json
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

import mini_oracle

OUT = HERE / "fixtures" / "mini"
SOURCE = ROOT / "data" / "raw"
FILES = [("HNI", 2020), ("HUE", 2020), ("DNG", 2020)]


def sha256_bytes(b):
    return hashlib.sha256(b).hexdigest()


def idx(h, t):
    return h["time"].index(t)


def drop(h, t):
    i = idx(h, t)
    for k in h:
        del h[k][i]


def defects(loc, h):
    if loc == "HUE":
        i = idx(h, "2020-03-01T10:00")
        for k in h:
            h[k].insert(i + 1, h[k][i])
        drop(h, "2020-06-15T03:00")
        drop(h, "2020-06-15T04:00")
    elif loc == "DNG":
        h["temperature_2m"][idx(h, "2020-07-01T12:00")] = 99.0
        h["precipitation"][idx(h, "2020-07-20T15:00")] = -1.0
        for hour in range(5):
            drop(h, f"2020-08-10T{hour:02d}:00")
    elif loc == "HNI":
        h["relative_humidity_2m"][idx(h, "2020-02-10T08:00")] = None
        h["relative_humidity_2m"][idx(h, "2020-02-11T09:00")] = 120.0
        h["precipitation"][idx(h, "2020-09-05T10:00")] = None


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    manifest = []
    for loc, year in FILES:
        src = SOURCE / loc / f"{loc}_{year}.json.gz"
        src_bytes = src.read_bytes()
        payload = json.loads(gzip.decompress(src_bytes))
        defects(loc, payload["hourly"])
        rel = f"raw/{loc}/{loc}_{year}.json.gz"
        dst = OUT / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        data = gzip.compress(body, compresslevel=9, mtime=0)  # mtime=0 để tạo lại ra đúng sha256 cũ
        dst.write_bytes(data)
        manifest.append({"file": rel, "kind": "hourly", "location_id": loc, "year": year,
                         "n_records": len(payload["hourly"]["time"]), "bytes_gz": len(data),
                         "sha256": sha256_bytes(data), "source_file": f"data/{rel}",
                         "source_sha256": sha256_bytes(src_bytes)})
    (OUT / "manifest.jsonl").write_text("".join(json.dumps(m) + "\n" for m in manifest), encoding="utf-8")
    exp = mini_oracle.expected_view(mini_oracle.run(OUT))
    (OUT / "expected.json").write_text(json.dumps(exp, indent=1, ensure_ascii=False, default=str) + "\n",
                                       encoding="utf-8")
    print(json.dumps({k: v for k, v in exp.items() if k not in ("gold", "rejects")}, indent=1, ensure_ascii=False))


if __name__ == "__main__":
    main()
