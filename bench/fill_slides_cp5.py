"""Điền slide Checkpoint 5 vào mẫu của thầy từ số liệu trong reports/cp5

    python bench/fill_slides_cp5.py <mẫu.pptx> reports/checkpoint5_slides.pptx
"""
import json
import sys
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import PP_ALIGN
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
R = ROOT / "reports" / "cp5"
Q = json.loads((R / "quality.json").read_text(encoding="utf-8"))
SV = json.loads((R / "serving.json").read_text(encoding="utf-8"))
BM = json.loads((R / "benchmark_summary.json").read_text(encoding="utf-8"))
RR = json.loads((R / "rerun.json").read_text(encoding="utf-8"))
ST = json.loads((R / "storage_summary.json").read_text(encoding="utf-8"))
COMMIT = "f50973f (tag cp5)"
INK, TEAL, BROWN, MUTED = RGBColor(0x21, 0x35, 0x47), RGBColor(0x08, 0x7F, 0x8C), RGBColor(0xA7, 0x6B, 0x45), RGBColor(0x52, 0x67, 0x7B)
FONT, MONO = "Aptos", "Courier New"


def vn(x, d=1):
    return f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def shape(slide, name):
    return next(s for s in slide.shapes if s.name == name)


def write(sh, lines, size=13, color=INK, font=FONT, space=4):
    """Ghi các dòng vào ô chữ. Mỗi dòng: str hoặc list (text, bold). Dòng bắt đầu '• ' là gạch đầu dòng."""
    tf = sh.text_frame
    tf.clear()
    tf.word_wrap = True
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(space)
        runs = [(line, False)] if isinstance(line, str) else line
        for text, bold in runs:
            r = p.add_run()
            r.text = text
            r.font.size = Pt(size)
            r.font.bold = bold
            r.font.name = font
            r.font.color.rgb = color


def table(slide, x, y, w, rows, col_w, size=11, header_color=TEAL):
    t = slide.shapes.add_table(len(rows), len(rows[0]), Inches(x), Inches(y), Inches(w), Inches(0.28 * len(rows))).table
    for ci, cw in enumerate(col_w):
        t.columns[ci].width = Inches(cw)
    for ri, row in enumerate(rows):
        t.rows[ri].height = Inches(0.28)
        for ci, val in enumerate(row):
            c = t.cell(ri, ci)
            c.margin_left = c.margin_right = Inches(0.05)
            c.margin_top = c.margin_bottom = Inches(0.02)
            c.text = str(val)
            p = c.text_frame.paragraphs[0]
            p.alignment = PP_ALIGN.LEFT if ci == 0 else PP_ALIGN.RIGHT
            run = p.runs[0]
            run.font.size = Pt(size)
            run.font.name = FONT
            run.font.bold = ri == 0
            run.font.color.rgb = RGBColor(0xFF, 0xFF, 0xFF) if ri == 0 else INK
            c.fill.solid()
            c.fill.fore_color.rgb = header_color if ri == 0 else (RGBColor(0xF3, 0xF6, 0xF8) if ri % 2 else RGBColor(0xFF, 0xFF, 0xFF))
    return t


def diagram(slide, x0, y0):
    """Sơ đồ Bronze -> Silver -> Gold -> Serving bằng hình khối PowerPoint"""
    boxes = [("BRONZE", ["340 JSON.gz", "manifest sha256", "32 MB, bất biến"], BROWN),
             ("SILVER", ["Parquet / tỉnh", "1 tỉnh × 1 giờ", "2,98 tr dòng"], TEAL),
             ("GOLD", ["monthly_climate", "1 tỉnh × 1 tháng", "4.080 dòng"], BROWN),
             ("SERVING", ["Spark SQL", "API FastAPI", "top tỉnh mưa"], TEAL)]
    w, h, gap = 1.22, 1.22, 0.2
    for i, (name, lines, color) in enumerate(boxes):
        x = x0 + i * (w + gap)
        b = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y0), Inches(w), Inches(h))
        b.adjustments[0] = 0.12
        b.fill.solid()
        b.fill.fore_color.rgb = RGBColor(0xF6, 0xF9, 0xFA)
        b.line.color.rgb = color
        b.line.width = Pt(1.5)
        b.name = f"Layer {name}"
        tf = b.text_frame
        tf.margin_left = tf.margin_right = Inches(0.04)
        tf.word_wrap = True
        for j, text in enumerate([name] + lines):
            p = tf.paragraphs[0] if j == 0 else tf.add_paragraph()
            p.alignment = PP_ALIGN.CENTER
            r = p.add_run()
            r.text = text
            r.font.size = Pt(12 if j == 0 else 10)
            r.font.bold = j == 0
            r.font.name = "Calibri"
            r.font.color.rgb = color if j == 0 else INK
        if i < len(boxes) - 1:
            c = slide.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(x + w), Inches(y0 + h / 2),
                                           Inches(x + w + gap), Inches(y0 + h / 2))
            c.line.color.rgb = MUTED
            c.line.width = Pt(1.5)
            c.line._get_or_add_ln().append(c.line._get_or_add_ln().makeelement(
                "{http://schemas.openxmlformats.org/drawingml/2006/main}tailEnd", {"type": "triangle"}))


def main():
    prs = Presentation(sys.argv[1])
    s1, s2, s3, s4, s5, s6 = prs.slides
    lay = BM["layouts"]
    pt, sc = BM["queries"]["point"], BM["queries"]["scan"]

    # 1. Kiến trúc
    write(shape(s1, "TextBox 4"), [f"Nhóm: Thắng, Quân, Tùng, Văn  |  Đề tài: Thời tiết Việt Nam (Open-Meteo ERA5)  |  Commit: {COMMIT}"],
          size=14, color=MUTED)
    body = shape(s1, "TextBox 11")
    write(body, [""], size=4)
    diagram(s1, 0.85, 4.25)
    cap = s1.shapes.add_textbox(Inches(0.85), Inches(5.55), Inches(5.49), Inches(0.8))
    write(cap, ["Bronze không bao giờ bị sửa (kiểm sha256 mỗi lần chạy).",
                "Silver/Gold ghi overwrite theo snapshot; dòng loại → rejects."], size=11, color=MUTED, space=2)
    write(shape(s1, "TextBox 16"), [
        [("Workload: ", True), ("báo cáo tỉnh × tháng; truy vấn lọc theo tỉnh và quét toàn bộ.", False)],
        [("Parquet snappy ", True), (f"thay CSV: nhỏ hơn 89–93%, nhanh {vn(sc['parquet']['speedup_vs_csv'],1)}× khi quét.", False)],
        [("Silver partition theo tỉnh: ", True), ("340 file nhỏ → 34 file (~1,3 MB).", False)],
        [("Gold 1 file ", True), ("(107 KB), không partition vì chỉ 4.080 dòng.", False)],
        [("Không dùng MongoDB/SQL DB: ", True), ("chưa có nhu cầu tra cứu document hay giao dịch.", False)],
    ], size=12, space=3)

    # 2. Silver & Gold
    write(shape(s2, "TextBox 4"), [f"Snapshot {ST['snapshot_id']}: 340 file ERA5, 34 tỉnh × 2016–2025; làm sạch R1–R6, trùng khóa → rejects"],
          size=14, color=MUTED)
    write(shape(s2, "TextBox 11"), [
        [("Path: ", True), ("data/clean/hourly", False)],
        [("Grain: ", True), ("1 tỉnh × 1 giờ, khóa (location_id, ts)", False)],
        [("Rows: ", True), ("2.980.848; rejects 0", False)],
        [("Schema: ", True), ("28 cột, ts timestamp, số đo double", False)],
        [("Partition: ", True), ("location_id → 34 thư mục, 34 file, 44,0 MB", False)],
        [("Null policy: ", True), ("khóa không null; ngoài ngưỡng → null; không nội suy mưa", False)],
    ], size=12, space=3)
    write(shape(s2, "TextBox 16"), [
        [("Grain: ", True), ("1 tỉnh × 1 tháng, 4.080 dòng = 34 × 120", False)],
        [("avg_temp_c ", True), ("= Σ nhiệt độ / số giờ", False)],
        [("total_precip_mm ", True), ("= Σ mưa ngày (01:00 → 00:00 hôm sau)", False)],
        [("rain_days ", True), ("≥ 1 mm; ", False), ("hot_days ", True), ("Tmax ≥ 35 °C", False)],
        [("Cộng bằng số nguyên 0,1 mm / 0,1 °C ", True), ("→ đối soát chính xác", False)],
        [("Mẫu: ", True), ("Huế 10/2020: 1.282,9 mm, 27 ngày mưa", False)],
    ], size=12, space=3)

    # 3. Serving
    write(shape(s3, "TextBox 4"), ["Người dùng: cán bộ phòng chống thiên tai / phóng viên – “tháng X năm Y tỉnh nào mưa nhiều nhất?”"],
          size=14, color=MUTED)
    write(shape(s3, "TextBox 11"), [
        "SELECT location_name, total_precip_mm,",
        "       rain_days, max_daily_precip_mm",
        "FROM gold_monthly_climate",
        "WHERE year = 2024 AND month = 9",
        "ORDER BY total_precip_mm DESC",
        "LIMIT 5",
        "",
        "GET /api/gold/top-rain?year=2024&month=9&n=5",
    ], size=11, font=MONO, space=0)
    write(shape(s3, "TextBox 16"), [""], size=4)
    rows = [("Tỉnh", "Mưa (mm)", "Ngày mưa", "Max ngày")]
    for r in SV["rows"]:
        rows.append((r["location_name"], vn(r["total_precip_mm"]), r["rain_days"], vn(r["max_daily_precip_mm"])))
    table(s3, 6.96, 4.25, 5.49, rows, [1.75, 1.25, 1.15, 1.34], size=11)
    note = s3.shapes.add_textbox(Inches(6.96), Inches(6.0), Inches(5.49), Inches(0.4))
    write(note, [f"Tháng 9/2024 (bão Yagi). Snapshot {SV['snapshot_id']}; API cho cùng kết quả."], size=10, color=MUTED)

    # 4. Benchmark
    env = BM["environment"]
    write(shape(s4, "TextBox 4"), [f"Spark {env['spark']} local[8], 8g; CSV không nén vs Parquet snappy; 1 warm-up + 5 vòng xoay thứ tự; không cache"],
          size=14, color=MUTED)
    write(shape(s4, "TextBox 11"), [""], size=4)
    names = {"csv": "CSV", "parquet": "Parquet", "parquet_ly": "Parq. tỉnh/năm", "parquet_l": "Parq. tỉnh (mới)"}
    rows = [("Phương án", "MB / file", "Point (s)", "Scan (s)")]
    for k in ("csv", "parquet", "parquet_ly", "parquet_l"):
        rows.append((names[k], f"{vn(lay[k]['mb'])} / {lay[k]['files']}", vn(pt[k]["median_s"], 3), vn(sc[k]["median_s"], 3)))
    table(s4, 0.85, 4.25, 5.49, rows, [1.65, 1.38, 1.18, 1.28], size=11)
    note = s4.shapes.add_textbox(Inches(0.85), Inches(5.75), Inches(5.49), Inches(0.6))
    write(note, ["Median 5 lần; point = 1 tỉnh × 1 năm, scan = quét toàn bộ.",
                 f"Load server {vn(env['load_avg_start'],0)}–{vn(env['load_avg_end'],0)} (dùng chung)."], size=10, color=MUTED, space=1)
    write(shape(s4, "TextBox 16"), [
        "• Parquet nhỏ hơn CSV 89–93%, nhanh 4–7,6× (máy này)",
        "• Silver mới: PartitionFilters location_id = HUE, đọc 1/34 file",
        "• Tỉnh/năm đọc 1/340 file nhưng chậm hơn: nhiều file nhỏ",
        "• Parquet phẳng nhanh nhất, nhưng luôn đọc hết 8 file",
        "• Giới hạn: local mode, OS cache, load cao",
    ], size=12, space=3)

    # 5. Correctness & rerun
    s1q = Q["S1_input_reconciliation"]
    write(shape(s5, "TextBox 4"), [f"Commit {COMMIT}  |  reports/cp5/quality.json, rerun.json  |  9/9 quality checks PASS"],
          size=14, color=MUTED)
    write(shape(s5, "TextBox 11"), [
        f"• Input {vn(s1q['input'],0)} = accepted {vn(s1q['accepted'],0)} + rejected {s1q['rejected']}",
        "• Khóa (location_id, ts) duy nhất, 0 khóa null",
        "• Gold 4.080 dòng = 4.080 khóa tỉnh × năm × tháng",
        f"• Σ mưa Gold = Silver = {vn(Q['G2_gold_kpi_vs_silver']['precip_tenths'][0],0)} (0,1 mm)",
        "• Serving = tính lại từ Silver (exceptAll 2 chiều)",
        "• Bronze còn nguyên sha256 (340 file)",
    ], size=12, space=3)
    write(shape(s5, "TextBox 16"), [
        "• Chạy lại clean.py + storage.py, cùng snapshot",
        f"• Silver {vn(RR['silver_rows'][0],0)} → {vn(RR['silver_rows'][1],0)} dòng, không nhân đôi",
        "• Tổng mưa / nhiệt độ từng tỉnh giống nhau",
        f"• Gold {vn(RR['gold_rows'][0],0)} → {vn(RR['gold_rows'][1],0)} dòng, giống từng giá trị",
        "• Ghi overwrite thư mục của nhóm, không append",
    ], size=12, space=3)

    # 6. Kết luận
    write(shape(s6, "TextBox 4"), ["github.com/Riahihi/Big-data · nhánh checkpoint-5 · reports/checkpoint5.md · reports/cp5/"],
          size=14, color=MUTED)
    write(shape(s6, "TextBox 11"), [
        [("Giữ: ", True), ("Parquet snappy; Silver theo tỉnh; Gold 1 file; Spark SQL + API.", False)],
        [("Đánh đổi: ", True), ("Parquet phẳng nhanh hơn ~0,1 s ở 3 triệu dòng, nhưng Silver theo tỉnh chỉ đọc 1/34 dữ liệu, lợi hơn khi data lớn.", False)],
        [("Rủi ro: ", True), ("overwrite không nguyên tử; data ×100 cần chia thêm theo năm; cập nhật theo ngày dễ sinh file nhỏ.", False)],
    ], size=12, space=4)
    write(shape(s6, "TextBox 16"), [
        [("B13: ", True), ("dữ liệu giờ mới (API forecast/trạm), trễ ~1 giờ, ghi Bronze theo ngày.", False)],
        [("B14: ", True), ("micro-batch cập nhật Silver/Gold, giữ nguyên output contract của Gold.", False)],
        [("Việc tiếp: ", True), ("compaction khi append; thử Delta/Iceberg cho ghi nguyên tử.", False)],
    ], size=12, space=4)

    notes = [
        "Kiến trúc của nhóm có 4 tầng. Bronze là 340 file JSON gốc tải từ Open-Meteo cùng manifest sha256, không bao giờ sửa; mỗi lần chạy "
        "pipeline đều kiểm lại sha256. Silver là dữ liệu sạch theo giờ, Parquet, chia thư mục theo tỉnh. Gold là bảng tháng theo tỉnh. "
        "Serving là Spark SQL và một API. Nhóm chọn Parquet vì nhỏ hơn CSV 89 đến 93 phần trăm và nhanh hơn nhiều; không dùng MongoDB vì "
        "chưa có ứng dụng cần tra cứu document. (khoảng 70 giây)",
        "Silver: một dòng là một tỉnh trong một giờ, khóa location_id và ts, gần 3 triệu dòng. Dòng trùng khóa được đưa vào bảng rejects "
        "kèm lý do, lần này 0 dòng. Gold: một dòng là một tỉnh trong một tháng, 4.080 dòng. Lượng mưa và nhiệt độ được cộng ở dạng số nguyên "
        "đơn vị 0,1 nên đối soát với Silver khớp tuyệt đối. Ví dụ Huế tháng 10/2020 mưa 1.282,9 mm. (khoảng 60 giây)",
        "Demo: câu hỏi là tháng 9 năm 2024 tỉnh nào mưa nhiều nhất. Truy vấn Spark SQL đọc bảng Gold, kết quả đứng đầu là Ninh Bình, "
        "Hưng Yên, Hà Nội, đúng với bão Yagi. API của web cho cùng kết quả. Nhóm kiểm lại bằng cách tính cùng câu hỏi trực tiếp từ Silver, "
        "hai kết quả giống nhau. (khoảng 60 giây, có thể chạy python pipeline/storage.py hoặc mở API)",
        "Benchmark: cùng dữ liệu Silver, 4 phương án, mỗi phương án 1 lần warm-up và 5 lần đo xoay thứ tự. Parquet nhỏ hơn CSV khoảng "
        "90 phần trăm và nhanh 4 đến 7 lần. Layout cũ chia theo tỉnh và năm có 340 file nhỏ nên chậm nhất trong các phương án Parquet, "
        "vì vậy nhóm đổi sang chia theo tỉnh, 34 file. Parquet phẳng vẫn nhanh nhất ở quy mô này, nhóm nói rõ đánh đổi ở slide cuối. "
        "Server dùng chung đang tải cao nên số liệu chỉ để so sánh tương đối. (khoảng 60 giây)",
        "Quality gate có 9 kiểm tra, đều đạt: input bằng accepted cộng rejected, khóa duy nhất, grain Gold duy nhất, tổng KPI Gold bằng "
        "Silver, kết quả serving khớp. Chạy lại toàn bộ trên cùng snapshot thì số dòng không đổi và Gold giống từng giá trị, vì nhóm ghi "
        "overwrite chứ không append. (khoảng 45 giây)",
        "Kết luận: giữ Parquet, Silver chia theo tỉnh, Gold một file. Rủi ro: ghi đè không phải giao dịch nguyên tử, dữ liệu tăng 100 lần thì "
        "cần chia thêm theo năm. Buổi 13 nhóm sẽ thêm nguồn dữ liệu theo giờ mới và cập nhật theo micro-batch, giữ nguyên bảng Gold. "
        "(khoảng 30 giây)",
    ]
    for slide, text in zip(prs.slides, notes):
        slide.notes_slide.notes_text_frame.text = text
    prs.save(sys.argv[2])
    print("saved", sys.argv[2])


if __name__ == "__main__":
    main()
