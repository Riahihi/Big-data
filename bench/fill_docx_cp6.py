"""Điền phần "Mẫu báo cáo Checkpoint 6" trong file brief của thầy, số liệu đọc từ reports/cp6

    pip install python-docx
    python bench/fill_docx_cp6.py <brief.docx> reports/checkpoint6_brief.docx
"""
import copy
import csv
import json
import re
import sys
from pathlib import Path

import docx

ROOT = Path(__file__).resolve().parent.parent
R = ROOT / "reports" / "cp6"


def rows_of(name):
    with (R / name).open(encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def set_text(cell_or_par, text):
    pars = cell_or_par.paragraphs if hasattr(cell_or_par, "paragraphs") else [cell_or_par]
    p = pars[0]
    if p.runs:
        p.runs[0].text = text
        for r in p.runs[1:]:
            r._r.getparent().remove(r._r)
    else:
        p.add_run(text)
    for extra in pars[1:]:
        extra._p.getparent().remove(extra._p)


def fill_table(table, data, template_row=1):
    """Ghi data (list các list) từ dòng template_row trở đi, thiếu dòng thì nhân bản dòng mẫu"""
    proto = copy.deepcopy(table.rows[template_row]._tr)
    while len(table.rows) - template_row < len(data):
        table._tbl.append(copy.deepcopy(proto))
    while len(table.rows) - template_row > len(data):
        table._tbl.remove(table.rows[-1]._tr)
    for row, values in zip(table.rows[template_row:], data):
        for cell, v in zip(row.cells, values):
            set_text(cell, v)


def issue_rows():
    text = (ROOT / "reports" / "issue-log.md").read_text(encoding="utf-8")
    out = []
    for line in text.splitlines():
        m = re.match(r"\| (I\d+) \| (P\d) \| (.+?) \| (.*?) \| (.*?) \| (.*?) \| (.*?) \|$", line)
        if m:
            iid, sev, desc, owner, due, test, status = m.groups()
            short = re.sub(r"`", "", desc.split(". ")[0])
            out.append([f"{iid} {sev} – {short} ({status})", f"{owner or '–'} / {due or '–'}", re.sub(r"`", "", test)])
    return out


def main():
    d = docx.Document(sys.argv[1])
    rec = json.loads((R / "full" / "f01_run_record.json").read_text(encoding="utf-8"))
    tests = rows_of("test-results.csv") + rows_of("test-results-full.csv")
    commit = rec["commit"]

    for p in d.paragraphs:
        if p.text.startswith("Nhóm: ____"):
            set_text(p, "Nhóm: Thắng, Quân, Tùng, Văn   Đề tài: Nhiệt độ và lượng mưa Việt Nam theo giờ (Open-Meteo ERA5, "
                        "PySpark)\nThành viên: Phan Duy Minh Thắng 21T1020694, Lê Anh Quân 22T1020710, Lê Trần Khánh Tùng "
                        f"21T1020819, Đậu Hà Văn 21T1020826   Commit/Repo: github.com/Riahihi/Big-data, nhánh checkpoint-6, "
                        f"commit {commit}")
        elif p.text.startswith("Một kết quả đã chứng minh"):
            set_text(p, "Một kết quả đã chứng minh: chạy 1 lệnh từ Bronze đến serving, Gold khớp oracle Python thuần từng ô, "
                        "chạy lại ra đúng kết quả cũ (T01–T06 6/6, F01–F04 4/4 PASS)\n"
                        "Một rủi ro còn lại: hướng dẫn README mới chạy lại từ đầu trên Linux, chưa chạy lại trên Windows (I07)\n"
                        "Việc tiếp theo / người / hạn: Tùng chạy README bước 2–6 trên Windows, xác nhận T01–T06 6/6 PASS, "
                        "trước Buổi 15")

    fill_table(d.tables[3], [[t["test_id"], t["expected"], t["actual"], t["status"], t["evidence"].split("; ")[0]]
                             for t in tests])
    bm = json.loads((R / "benchmark_summary.json").read_text(encoding="utf-8"))
    med = bm["median_s"]
    fill_table(d.tables[6], [
        ["1 – Architecture", "Open-Meteo ERA5 → Bronze (340 JSON.gz + manifest sha256) → Silver Parquet theo tỉnh + rejects → "
                             "Gold tỉnh × tháng → Spark SQL / FastAPI. Batch vì dữ liệu lịch sử, câu hỏi theo tháng. "
                             "Giới hạn: Spark local 1 máy."],
        ["2 – End-to-end", f"python run_pipeline.py --skip-ingest --only clean analysis storage; run_id {rec['run_id']}, "
                           f"{rec['elapsed_s']} s, snapshot 3d01598cff1f, 2.980.848 dòng → Gold 4.080 dòng, quality 9/9; "
                           "top mưa 9/2024 Ninh Bình 807,8 mm."],
        ["3 – Tests", "T01–T06 trên fixture 3 tỉnh × 2020 có chèn 8 lỗi: 6/6 PASS; F01–F04 trên dữ liệu thật: 4/4 PASS. "
                      "Chi tiết: reports/cp6/test-results.csv, test-results-full.csv, log trong reports/cp6/e2e."],
        ["4 – Benchmark", f"Top 5 tỉnh mưa/tháng: tính từ Silver {med['silver_spark']:.2f} s, Spark SQL trên Gold "
                          f"{med['gold_spark']:.2f} s, API {med['gold_api'] * 1000:.0f} ms (median {bm['rounds']} lần, cùng kết "
                          "quả). Run log từng lần chạy, /api/status cho tuổi Gold và p50/p95 API."],
        ["5 – Readiness", "CONDITIONAL: E2E và test đạt trên Linux, còn I07 (Windows) P1 mở; README từng bước, dữ liệu gốc "
                          "trong repo, không có secrets."],
        ["6 – Next action", "I07 Tùng (Windows), I04 Thắng (advanced.py), I08 Tùng (merge main), I09 Quân (đo lại trên "
                            "máy riêng), trước Buổi 15; demo 5 phút có phương án dự phòng bằng log/JSON đã lưu."],
    ])
    fill_table(d.tables[7], issue_rows())
    d.save(sys.argv[2])
    print("saved", sys.argv[2])


if __name__ == "__main__":
    main()
