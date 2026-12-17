"""Bronze: đối chiếu file gốc với manifest trước khi xử lý

Hợp đồng dữ liệu của tầng Bronze:
  - mỗi file data/raw/<ID>/<ID>_<năm>.json.gz phải có 1 dòng trong manifest.jsonl (kind = hourly)
  - sha256 của file phải giống trong manifest, không có file lạ ngoài manifest
  - snapshot_id = 12 ký tự đầu sha256 của danh sách sha256 (đã sắp xếp), đổi 1 byte là đổi snapshot

clean.py và storage.py gọi require_bronze() trước khi chạy Spark, sai thì dừng luôn, không ghi gì.
"""
import hashlib
import json

from pipeline import config as C


class BronzeError(Exception):
    pass


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def manifest_records(kind="hourly"):
    """Đọc manifest, mỗi file lấy bản ghi cuối (tải lại thì bản sau thay bản trước)"""
    if not C.MANIFEST.exists():
        raise BronzeError(f"không thấy {C.MANIFEST.name} trong thư mục dữ liệu, hãy chạy python pipeline/ingest.py")
    last = {}
    for line in C.MANIFEST.read_text(encoding="utf-8").splitlines():
        if line.strip():
            rec = json.loads(line)
            if rec.get("kind", "hourly") == kind:
                last[rec["file"]] = rec
    return [last[f] for f in sorted(last)]


def snapshot_id(records):
    return hashlib.sha256("".join(sorted(r["sha256"] for r in records)).encode()).hexdigest()[:12]


def verify_bronze():
    records = manifest_records()
    missing = [r["file"] for r in records if not (C.DATA / r["file"]).is_file()]
    bad = [r["file"] for r in records if r["file"] not in missing and sha256(C.DATA / r["file"]) != r["sha256"]]
    listed = {r["file"] for r in records}
    on_disk = sorted(p.relative_to(C.DATA).as_posix() for p in C.RAW_DIR.glob("*/*.json.gz"))
    extra = [f for f in on_disk if f not in listed]
    return {
        "files": len(records),
        "rows_in_manifest": sum(r["n_records"] for r in records),
        "bytes_gz": sum((C.DATA / r["file"]).stat().st_size for r in records if r["file"] not in missing),
        "years": sorted({int(r["year"]) for r in records}),
        "locations": sorted({r["location_id"] for r in records}),
        "missing": missing,
        "sha256_mismatch": bad,
        "not_in_manifest": extra,
        "snapshot_id": snapshot_id(records),
        "passed": bool(records) and not missing and not bad and not extra,
    }


def problems(b):
    out = []
    if not b["files"]:
        out.append("manifest không có file hourly nào")
    if b["missing"]:
        out.append(f"thiếu {len(b['missing'])}/{b['files']} file, vd {b['missing'][:3]}")
    if b["sha256_mismatch"]:
        out.append(f"{len(b['sha256_mismatch'])} file sai sha256, vd {b['sha256_mismatch'][:3]}")
    if b["not_in_manifest"]:
        out.append(f"{len(b['not_in_manifest'])} file không có trong manifest, vd {b['not_in_manifest'][:3]}")
    return out


def require_bronze():
    b = verify_bronze()
    if not b["passed"]:
        raise BronzeError("Bronze không khớp manifest: " + "; ".join(problems(b)))
    return b
