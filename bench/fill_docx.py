"""Điền mục 10 (Mẫu Checkpoint Report) trong file brief Word của thầy

    python bench/fill_docx.py <brief.docx> reports/checkpoint4_report.docx
"""
import copy
import sys

import docx
from docx.shared import Pt

NHOM = "Phan Duy Minh Thắng, Lê Anh Quân, Lê Trần Khánh Tùng, Đậu Hà Văn"

SECTIONS = {
    "A. Baseline": [
        "Workload: python pipeline/clean.py (bước tốn nhất của pipeline) trên 340 file JSON gốc Open-Meteo ERA5 "
        "(32 MB nén, 184 MB JSON), 2.980.848 bản ghi giờ của 34 tỉnh, 2016-2025.",
        "Output: data/clean/hourly (Parquet, partition location_id/year) và data/results/quality_report.",
        "Resources: Spark 4.0.1, Python 3.12.5, Java 17, local[8], driver memory 8g, server 80 luồng dùng chung.",
        "Configs: spark.sql.shuffle.partitions = 32, AQE bật (mặc định), raw được cache() sẵn trong code.",
        "Đo bằng bench/clean_bench.py (Spark event log, không sửa code pipeline), 1 warm-up + 5 lần, chạy xen kẽ với bản after: "
        "117,7 / 128,4 / 122,2 / 128,8 / 161,4 s. Median 128,4 s. Rows out 2.980.848.",
        "Commit baseline: 2d75def (tag cp4-baseline). Số liệu: reports/benchmark.csv.",
    ],
    "B. Bottleneck evidence": [
        "Observation: các stage có toán tử Window chiếm 417,7 / 545,6 s executor time (77%). Nối stage với action qua "
        "spark.sql.execution.id: quality.toPandas() 35,9 s, ghi hourly 29,7 s, ghi quality_report 31,9 s; cả 3 đều chạy lại "
        "chuỗi window (18-19 toán tử Window trong plan mỗi action).",
        "Spill = 0; max task gần như không đổi sau tối ưu → không phải skew. Evidence: reports/explain-before.txt.",
        "Bottleneck claim: chúng tôi cho rằng bước clean chậm vì chuỗi window nội suy (4 biến × 2 chiều, cộng khử trùng) bị Spark "
        "tính lại cho cả 3 action, do DataFrame clean không được persist.",
    ],
    "C. Hypothesis & change": [
        "Hypothesis: Nếu bước clean chậm vì chuỗi window nội suy bị tính lại cho 3 action, thì khi persist clean một lần, chúng tôi "
        "kỳ vọng số lượt stage window nặng giảm 3 → 1, shuffle read giảm khoảng 2/3 và runtime giảm khoảng 1/3, trong khi số dòng, "
        "tổng nhiệt độ, tổng mưa và bảng chất lượng giữ nguyên.",
        "Before: q = quality.toPandas() ngay sau build_clean(spark).",
        "After: clean = clean.persist(StorageLevel.MEMORY_AND_DISK) trước toPandas, clean.unpersist() cuối hàm "
        "(commit 5701d22, tag cp4-optimized, 4 dòng). Mọi config và input khác giữ nguyên.",
        "Expected signal: chỉ 1 lượt stage window nặng; 2 action sau đọc InMemoryTableScan; shuffle read và số job giảm.",
    ],
    "D. Before/After": [
        "Median 5 lần, chạy xen kẽ, cùng input/resources. Theo từng cặp liền nhau: +1,1 / −45,3 / −42,6 / −37,0 / −21,9 % "
        "(cặp 1 chậm hơn vì load server tăng 20 → 92,6 lúc chạy bản after).",
    ],
    "E. Correctness": [
        "So trực tiếp output của 2 commit bằng pandas/pyarrow, không qua Spark (bench/compare_outputs.py → reports/correctness.json):",
        "A1. Số dòng 2.980.848 = 2.980.848: PASS",
        "A2. Số dòng theo 340 nhóm (location_id, year): PASS",
        "A3. Business metrics (tổng nhiệt độ 76.182.245,6; tổng mưa 698.682,7 mm; 0 giờ thiếu; 0 nội suy; 0 ô null; 34 địa điểm): PASS",
        "A4. Schema 26 cột + 2 cột partition: PASS",
        "A5. So khớp từng dòng sau khi sắp theo (location_id, ts): PASS",
        "A6. Bảng quality_report giống hệt: PASS. Ngoài ra 13 unit test PASS.",
    ],
    "F. Decision": [
        "KEEP. Runtime median giảm 36,8% (128,4 → 81,2 s). Các metric không phụ thuộc tải máy cũng đổi đúng giả thuyết: "
        "shuffle read −59%, 49 → 38 job, ghi hourly 29,7 → 6,7 s, ghi quality 31,9 → 1,6 s. Output không đổi.",
        "Hạn chế: server dùng chung, load 16,7–100,7 nên runtime dao động lớn (baseline 34%, after 69%); con số −36,8% là median trên "
        "máy này. Local mode 1 máy, ~3 triệu dòng; nếu dữ liệu tăng 10× cache sẽ tràn ra đĩa, cần đo lại spill.",
        "Next action: E02 persist dedup hoặc E03 ghi lại bảng pandas thay vì action Spark thứ 3, mỗi lần 1 thay đổi. "
        "Buổi 11: chọn storage format / Data Lake cho output.",
    ],
}

TABLE = [
    ("Metric", "Baseline", "After", "Δ"),
    ("Runtime median", "128,4 s", "81,2 s", "−36,8 %"),
    ("Executor run time", "545,6 s", "337,3 s", "−38,2 %"),
    ("Stage Window (executor)", "417,7 s", "215,9 s", "−48,3 %"),
    ("Shuffle read / write", "1.355,6 / 1.115,4 MB", "551,3 / 551,3 MB", "−59,3 / −50,6 %"),
    ("Số job / stage", "49 / 49", "38 / 38", "−11"),
    ("Spill", "0", "0", "0"),
    ("Max task / median task", "9,82 / 0,045 s", "10,43 / 0,041 s", "≈"),
    ("Output rows", "2.980.848", "2.980.848", "0"),
]


def main():
    d = docx.Document(sys.argv[1])
    ps = d.paragraphs
    start = next(i for i, p in enumerate(ps) if p.text.startswith("10."))
    head = ps[start + 1]
    for r in head.runs[1:]:
        r.text = ""
    head.runs[0].text = f"Nhóm: {NHOM}    Baseline commit: 2d75def (cp4-baseline)    Optimized commit: 5701d22 (cp4-optimized)"

    for i in range(start, len(ps)):
        title = ps[i].text.strip()
        if title not in SECTIONS:
            continue
        body = ps[i + 1]
        prompt = body.text.split("\n")[0]
        size = body.runs[0].font.size if body.runs else None
        for r in body.runs[1:]:
            r.text = ""
        body.runs[0].text = prompt
        body.runs[0].italic = True
        anchor = body._p
        for line in SECTIONS[title]:
            new = copy.deepcopy(body._p)
            anchor.addnext(new)
            anchor = new
            p = docx.text.paragraph.Paragraph(new, body._parent)
            for r in p.runs[1:]:
                r.text = ""
            p.runs[0].text = line
            p.runs[0].italic = False
            if size:
                p.runs[0].font.size = size
        if title == "D. Before/After":
            t = d.add_table(rows=len(TABLE), cols=4)
            t.style = d.styles["Table Grid"] if "Table Grid" in [s.name for s in d.styles] else t.style
            for ri, row in enumerate(TABLE):
                for ci, val in enumerate(row):
                    cell = t.cell(ri, ci)
                    cell.text = val
                    run = cell.paragraphs[0].runs[0]
                    run.font.size = Pt(9)
                    run.bold = ri == 0
                    # giữ cả bảng trên cùng 1 trang
                    cell.paragraphs[0].paragraph_format.keep_with_next = ri < len(TABLE) - 1
            anchor.addnext(t._tbl)

    d.save(sys.argv[2])
    print("saved", sys.argv[2])


if __name__ == "__main__":
    main()
