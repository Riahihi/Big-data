"""Điền 10 slide báo cáo cuối kỳ vào mẫu của thầy, số liệu đọc từ reports/final, reports/cp5, reports/cp6

    pip install python-pptx
    python bench/fill_slides_final.py <mẫu.pptx> reports/final_slides.pptx
"""
import csv
import json
import sys
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.dml import MSO_LINE_DASH_STYLE
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
REP = ROOT / "reports"
FINAL = REP / "final"
INK, MUTED, TEAL = RGBColor(0x19, 0x32, 0x47), RGBColor(0x52, 0x67, 0x7A), RGBColor(0x08, 0x7E, 0x82)
TINT, WHITE, LINE = RGBColor(0xEA, 0xF3, 0xF5), RGBColor(0xFF, 0xFF, 0xFF), RGBColor(0xC6, 0xD8, 0xDF)
FONT, MONO = "Aptos", "Courier New"
VALUE = 14


def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def results(path):
    with Path(path).open(encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def vn(x, d=1):
    return f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def shape(slide, name):
    return next(s for s in slide.shapes if s.name == name)


def write(sh, lines, size=VALUE, color=INK, space=3, bold_first=False, font=FONT, align=None):
    """Mỗi dòng là str hoặc list (text, đậm)"""
    tf = sh.text_frame
    tf.clear()
    tf.word_wrap = True
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(space)
        if align:
            p.alignment = align
        parts = [(line, bold_first and i == 0)] if isinstance(line, str) else line
        for text, bold in parts:
            r = p.add_run()
            r.text = text
            r.font.size = Pt(size)
            r.font.bold = bold
            r.font.name = font
            r.font.color.rgb = color


def box(slide, x, y, w, h, fill=None, line=None, shape_type=MSO_SHAPE.RECTANGLE, dash=False, name=None):
    s = slide.shapes.add_shape(shape_type, Inches(x), Inches(y), Inches(w), Inches(h))
    if fill is None:
        s.fill.background()
    else:
        s.fill.solid()
        s.fill.fore_color.rgb = fill
    if line is None:
        s.line.fill.background()
    else:
        s.line.color.rgb = line
        s.line.width = Pt(1.25)
        if dash:
            s.line.dash_style = MSO_LINE_DASH_STYLE.DASH
    s.shadow.inherit = False
    if name:
        s.name = name
    tf = s.text_frame
    tf.margin_left = tf.margin_right = Inches(0.08)
    tf.margin_top = tf.margin_bottom = Inches(0.04)
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    return s


def text(slide, x, y, w, h, lines, size=12, color=INK, align=PP_ALIGN.LEFT, font=FONT, bold_first=False, name=None):
    tb = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tb.text_frame.margin_left = tb.text_frame.margin_right = 0
    if name:
        tb.name = name
    write(tb, lines, size=size, color=color, space=2, bold_first=bold_first, font=font, align=align)
    return tb


def arrow(slide, x, y, w=0.32, h=0.26, color=INK):
    a = slide.shapes.add_shape(MSO_SHAPE.RIGHT_ARROW, Inches(x), Inches(y), Inches(w), Inches(h))
    a.fill.solid()
    a.fill.fore_color.rgb = color
    a.line.fill.background()
    a.shadow.inherit = False
    return a


def table(slide, x, y, w, h, rows, col_w=None, size=12, name=None):
    gt = slide.shapes.add_table(len(rows), len(rows[0]), Inches(x), Inches(y), Inches(w), Inches(h))
    if name:
        gt.name = name
    t = gt.table
    tblPr = t._tbl.tblPr
    style = tblPr.find(qn("a:tableStyleId"))
    if style is not None:
        style.text = "{5940675A-B579-460E-94D1-54222C63F5DA}"
    if col_w:
        for i, cw in enumerate(col_w):
            t.columns[i].width = Inches(cw)
    for i, row in enumerate(rows):
        for j, val in enumerate(row):
            c = t.cell(i, j)
            c.fill.solid()
            c.fill.fore_color.rgb = TINT if i == 0 else WHITE
            c.margin_left = c.margin_right = Inches(0.08)
            c.margin_top = c.margin_bottom = Inches(0.03)
            c.vertical_anchor = MSO_ANCHOR.MIDDLE
            tf = c.text_frame
            tf.clear()
            p = tf.paragraphs[0]
            p.alignment = PP_ALIGN.LEFT if j == 0 else PP_ALIGN.CENTER
            r = p.add_run()
            r.text = str(val)
            r.font.size = Pt(size)
            r.font.name = FONT
            r.font.bold = i == 0 or j == 0
            r.font.color.rgb = TEAL if (i == 0 or j == 0) else INK
    return gt


def remove(slide, names):
    for s in [s for s in slide.shapes if s.name in names]:
        s._element.getparent().remove(s._element)


def notes(slide, body):
    slide.notes_slide.notes_text_frame.text = body


def main():
    prs = Presentation(sys.argv[1])
    s = list(prs.slides)
    rec = load(FINAL / "full" / "f01_run_record.json")
    sv = load(FINAL / "full" / "f01_serving.json")
    cs = load(FINAL / "full" / "f01_clean_stats.json")
    fx = load(FINAL / "e2e" / "fingerprints.json")["reconciliation"]
    e01 = load(REP / "benchmark_summary.json")
    st = load(REP / "cp5" / "benchmark_summary.json")
    bm = load(REP / "cp6" / "benchmark_summary.json")
    tests = results(FINAL / "test-results.csv") + results(FINAL / "test-results-full.csv")
    steps = {x["step"]: x for x in rec["steps"]}
    commit = rec["commit"]
    n_t = sum(r["status"] == "PASS" for r in tests if r["test_id"].startswith("T"))
    n_f = sum(r["status"] == "PASS" for r in tests if r["test_id"].startswith("F"))
    top = sv["rows"]
    med, sp = bm["median_s"], bm["speedup_vs_silver"]
    b_med, a_med = e01["baseline"]["wall_s"]["median"], e01["after"]["wall_s"]["median"]

    # 1. Đề tài
    write(shape(s[0], "TextBox 4"), ["Nhiệt độ và lượng mưa theo giờ ở Việt Nam: pipeline PySpark Bronze → Gold"],
          size=28, color=INK, bold_first=True)
    write(shape(s[0], "TextBox 5"), [
        "Phan Duy Minh Thắng 21T1020694 · Lê Anh Quân 22T1020710 · Lê Trần Khánh Tùng 21T1020819 · Đậu Hà Văn 21T1020826",
        f"github.com/Riahihi/Big-data · nhánh checkpoint-7 · tag final · commit {commit}"], size=13, color=MUTED)
    write(shape(s[0], "TextBox 8"), [
        "Dữ liệu thời tiết theo giờ có sẵn nhưng rời rạc theo từng điểm: muốn biết tháng nào, tỉnh nào mưa nhiều "
        "nhất phải tự tải và cộng gần 3 triệu dòng"])
    write(shape(s[0], "TextBox 11"), [
        "Pipeline batch 1 lệnh: Bronze có sha256 → Silver Parquet → Gold tỉnh × tháng → Spark SQL, API, web 7 tab"])
    write(shape(s[0], "TextBox 14"), [
        "Người cần số liệu mưa, nhiệt theo tỉnh và tháng: theo dõi thiên tai, lập kế hoạch mùa vụ, làm báo cáo"])
    stats = [(vn(cs["raw_rows"], 0), "dòng theo giờ, snapshot " + sv["snapshot_id"]),
             ("34 × 10", "tỉnh × năm (2016–2025), 10 biến"),
             (f"{vn(rec['elapsed_s'])} s", "1 lệnh chạy Bronze → Gold"),
             (f"{n_t}/6 + {n_f}/4", "test T01–T06, F01–F04 PASS")]
    for i, (big, small) in enumerate(stats):
        x = 0.68 + i * (2.84 + 0.197)
        box(s[0], x, 5.55, 2.84, 1.1, fill=TINT, name=f"Stat {i + 1}")
        text(s[0], x + 0.18, 5.62, 2.5, 0.5, [big], size=22, color=TEAL, bold_first=True)
        text(s[0], x + 0.18, 6.13, 2.55, 0.45, [small], size=11, color=MUTED)
    notes(s[0], "Đề tài của nhóm là phân tích nhiệt độ và lượng mưa theo giờ ở Việt Nam. Dữ liệu Open-Meteo miễn phí nhưng "
                "mỗi lần chỉ tải được một điểm, nên nhóm làm một pipeline gom 34 tỉnh trong 10 năm, gần 3 triệu dòng, "
                "chạy bằng một lệnh và trả lời các câu hỏi theo tháng qua API và web.")

    # 2. Bài toán
    write(shape(s[1], "TextBox 5"), ["Đề gốc 10 điểm, 2019–2023, 3 câu hỏi; nhóm mở rộng 34 tỉnh, 2016–2025 để có đủ "
                                     "dữ liệu cho lưu trữ, serving và benchmark"], size=14, color=MUTED)
    write(shape(s[1], "TextBox 8"), ["Nhiệt độ TB tháng, tổng mưa tháng, 5 ngày mưa lớn nhất mỗi nơi; và tháng X "
                                     "tỉnh nào mưa nhiều nhất"])
    write(shape(s[1], "TextBox 11"), ["Tải và lưu nguyên bản có manifest; làm sạch R1–R6; Gold tỉnh × tháng; "
                                      "API top-rain, /api/status; web 7 tab"])
    write(shape(s[1], "TextBox 14"), ["1 lệnh < 5 phút trên 1 máy; chạy lại ra đúng kết quả cũ; lỗi thì giữ bảng "
                                      "cũ; serving < 1 s; ai clone cũng chạy được"])
    chips = [("1 lệnh < 5 phút", f"F01: {vn(rec['elapsed_s'])} s"), ("Chạy lại giống hệt", "T04, F04: hash bằng nhau"),
             ("Lỗi thì giữ bảng cũ", "T05: 4/4 trường hợp"), ("Serving < 1 s", f"API: {vn(med['gold_api'] * 1000, 0)} ms")]
    text(s[1], 0.68, 5.5, 6, 0.3, ["Tiêu chí thành công và số đo thật"], size=12, color=TEAL, bold_first=True)
    for i, (a, b) in enumerate(chips):
        x = 0.68 + i * (2.84 + 0.197)
        c = box(s[1], x, 5.88, 2.84, 0.78, line=TEAL, shape_type=MSO_SHAPE.ROUNDED_RECTANGLE, name=f"Criterion {i + 1}")
        c.adjustments[0] = 0.18
        write(c, [[(a, True)], [(b, False)]], size=12, color=INK, space=0, align=PP_ALIGN.CENTER)
    notes(s[1], "Nhóm giữ nguyên ba câu hỏi của đề và thêm câu hỏi serving: tháng nào tỉnh nào mưa nhiều nhất. "
                "Tiêu chí thành công đặt ra từ đầu và đều có số đo thật: một lệnh chạy dưới năm phút, chạy lại ra kết quả "
                "giống hệt, gặp lỗi thì không thay bảng đúng bằng bảng sai, API trả lời dưới một giây.")

    # 3. Dữ liệu và 5V
    write(shape(s[2], "TextBox 5"), [f"Open-Meteo Archive API, mô hình ERA5, giờ Việt Nam; {vn(cs['raw_rows'], 0)} dòng "
                                     "theo giờ, 10 biến, 2016–2025"], size=14, color=MUTED)
    write(shape(s[2], "TextBox 8"), [f"CC BY 4.0 (Open-Meteo, Copernicus ERA5). 340 file json.gz + manifest "
                                     f"(url, số dòng, sha256); snapshot {sv['snapshot_id']}"])
    write(shape(s[2], "TextBox 11"), ["Volume ~3 triệu dòng (607 MB nếu CSV); Velocity cập nhật theo năm → batch; "
                                      "Variety JSON lồng mảng, 10 biến; Veracity ô lưới 28 km"])
    write(shape(s[2], "TextBox 14"), ["Dữ liệu thật: 0 trùng, 0 thiếu giờ, 0 ngoài ngưỡng (F02); 12/2025 thiếu 1 giờ "
                                      "mưa → đánh dấu; fixture chèn 8 lỗi để test"])
    sz = st["layouts"]
    rows = [["Tầng", "Bronze json.gz", "CSV (so sánh)", "Silver Parquet", "Gold"],
            ["Dung lượng", "32,3 MB", f"{vn(sz['csv']['mb'])} MB", f"{vn(sz['parquet_l']['mb'])} MB", "0,11 MB"],
            ["Số dòng / file", f"{vn(cs['raw_rows'], 0)} / 340", f"{vn(cs['raw_rows'], 0)} / 8",
             f"{vn(cs['clean_rows'], 0)} / 34", "4.080 / 1"]]
    table(s[2], 0.68, 5.5, 11.95, 1.15, rows, col_w=[2.35, 2.4, 2.4, 2.4, 2.4], size=12, name="Layer sizes")
    notes(s[2], "Nguồn là Open-Meteo với mô hình ERA5, giấy phép CC BY 4.0. Mỗi file gốc có sha256 trong manifest, "
                "snapshot dùng trong báo cáo là 3d01598cff1f. Về 5V, nhóm không nói đây là dữ liệu rất lớn: 3 triệu dòng "
                "một máy vẫn chạy được. Dữ liệu thật rất sạch nên các quy tắc làm sạch được kiểm bằng bộ dữ liệu nhỏ có "
                "chèn 8 lỗi.")

    # 4. Kiến trúc: thay các dòng bằng sơ đồ
    write(shape(s[3], "TextBox 5"), ["Mọi khối dưới đây đều có code chạy thật; batch vì dữ liệu lịch sử, câu hỏi "
                                     "theo tháng/năm, không cần Kafka"], size=14, color=MUTED)
    remove(s[3], {"Rectangle 6", "TextBox 7", "TextBox 8", "Rectangle 9", "TextBox 10", "TextBox 11",
                  "Rectangle 12", "TextBox 13", "TextBox 14", "Rectangle 15", "TextBox 16", "TextBox 17"})
    layers = [("Open-Meteo", "API ERA5 theo giờ", "ingest.py", RGBColor(0x52, 0x67, 0x7A)),
              ("Bronze", "340 json.gz\nmanifest sha256", "kiểm sha256 trước Spark", RGBColor(0xA7, 0x6B, 0x45)),
              ("Silver", "Parquet theo tỉnh\n+ rejects", "R1–R6, đối soát số dòng", RGBColor(0x5B, 0x70, 0x83)),
              ("Gold", "tỉnh × tháng\n4.080 dòng", "quality gate 9 kiểm tra", RGBColor(0xB8, 0x86, 0x0B)),
              ("Serving", "Spark SQL, FastAPI\nweb 7 tab", "/api/status p50/p95", TEAL)]
    w, gap = 2.05, 0.425
    for i, (name, body, check, color) in enumerate(layers):
        x = 0.68 + i * (w + gap)
        h = box(s[3], x, 2.7, w, 0.5, fill=color, name=f"Layer {name}")
        write(h, [name], size=16, color=WHITE, bold_first=True, align=PP_ALIGN.CENTER)
        b = box(s[3], x, 3.2, w, 1.2, fill=WHITE, line=color, name=f"Layer {name} body")
        write(b, body.split("\n"), size=13, color=INK, space=0, align=PP_ALIGN.CENTER)
        c = box(s[3], x, 4.6, w, 0.62, fill=TINT, shape_type=MSO_SHAPE.ROUNDED_RECTANGLE, name=f"Check {name}")
        write(c, [check], size=11, color=INK, align=PP_ALIGN.CENTER)
        if i < len(layers) - 1:
            arrow(s[3], x + w + 0.05, 3.67)
    band = box(s[3], 0.68, 5.5, 11.95, 1.1, fill=RGBColor(0xF6, 0xF9, 0xFA), line=TEAL, dash=True, name="Orchestration")
    write(band, [[("run_pipeline.py  ", True), ("kiểm Python/Java/Bronze → run_id → log từng bước (data/logs) → "
                                                 "mã thoát 0 / 2 / mã lỗi", False)],
                 [("publish.py  ", True), ("Silver, rejects, Gold ghi vào .staging, kiểm tra đạt mới đổi tên thay bảng cũ",
                                           False)]], size=13, color=INK, space=2, align=PP_ALIGN.LEFT)
    notes(s[3], "Đây là kiến trúc đang chạy, không có khối nào chỉ nằm trên giấy. Bronze là file gốc kèm sha256, "
                "kiểm trước khi bật Spark. Silver là Parquet chia theo tỉnh. Gold là bảng tỉnh theo tháng, có 9 kiểm tra "
                "trước khi thay bảng cũ. Serving đọc Gold. run_pipeline.py điều khiển cả chuỗi, ghi run_id và log. "
                "Chưa có: cluster thật, lịch chạy tự động, cảnh báo.")

    # 5. Ingestion và Spark
    write(shape(s[4], "TextBox 5"), [f"Số dòng qua từng bước ở lần chạy thật F01 (run_id {rec['run_id']})"],
          size=14, color=MUTED)
    write(shape(s[4], "TextBox 8"), ["1 lần gọi API = 1 tỉnh × 1 năm; 429 thì chờ; chạy lại bỏ qua file đã có và "
                                     "sha256 khớp, không tải trùng"])
    write(shape(s[4], "TextBox 11"), ["R2 bỏ trùng → rejects; R3 lưới 24h left join tìm giờ thiếu; R4 ngoài ngưỡng → "
                                      "null; R5 nội suy ≤ 3h; R6 mưa lệch 1 giờ"])
    write(shape(s[4], "TextBox 14"), ["Câu 1–3 và Gold; trung bình cộng bằng decimal nên chạy lại không lệch 0,01; "
                                      "broadcast join bảng tỉnh, kiểm số dòng"])
    chain = [("Bronze", f"{vn(cs['raw_rows'], 0)}"), ("Silver", f"{vn(cs['clean_rows'], 0)} · {cs['rejected_rows']} reject"),
             ("Bảng ngày", f"{vn(steps['analysis']['metrics']['daily_rows'], 0)}"),
             ("Gold", f"{vn(steps['storage']['metrics']['gold_rows'], 0)}")]
    for i, (a, b) in enumerate(chain):
        x = 0.68 + i * (2.65 + 0.45)
        c = box(s[4], x, 5.55, 2.65, 1.05, fill=TINT, name=f"Rows {a}")
        write(c, [[(a, True)], [(b, False)]], size=14, color=INK, space=0, align=PP_ALIGN.CENTER)
        if i < len(chain) - 1:
            arrow(s[4], x + 2.71, 5.95)
    notes(s[4], "Quyết định đáng kể nhất ở bước xử lý là quy tắc R6: mưa ghi lúc 0 giờ là mưa của giờ cuối ngày hôm trước. "
                "Lúc đầu cộng từ 0 đến 23 giờ thì chỉ khớp 79% với dữ liệu ngày của Open-Meteo, sửa xong khớp 100%. "
                "Join lưới giờ và join bảng tỉnh đều kiểm số dòng, lệch là dừng. Số dòng ở dưới là từ lần chạy thật.")

    # 6. Storage và serving
    write(shape(s[5], "TextBox 5"), ["Bronze json.gz → Silver Parquet theo location_id → Gold 1 file; serving đọc Gold"],
          size=14, color=MUTED)
    write(shape(s[5], "TextBox 8"), [f"Parquet nhỏ hơn CSV {vn(sz['parquet_l']['saving_vs_csv_pct'])}%; partition theo tỉnh "
                                     "vì câu hỏi luôn lọc theo tỉnh; thêm năm → 340 file nhỏ, chậm hơn"])
    write(shape(s[5], "TextBox 11"), ["Spark SQL view gold_monthly_climate; API /api/gold/top-rain (pandas đọc Gold); "
                                      "/api/status, /api/health; tháng sai → 400"])
    write(shape(s[5], "TextBox 14"), ["python demo.py: chạy fixture 3 tỉnh trong thư mục tạm khoảng 70 s, rồi mở web "
                                      "trên dữ liệu thật"])
    code = box(s[5], 0.68, 5.5, 11.95, 1.15, fill=INK, name="Demo output")
    code.text_frame.margin_left = Inches(0.2)
    write(code, [f"$ python demo.py   → Gold 36 dòng; top 10/2020: Huế 1282,9 · Đà Nẵng 1115,3 · Hà Nội 339,4; "
                 "khớp tính tay: CÓ",
                 "$ GET /api/gold/top-rain?year=2024&month=9&n=3",
                 "  → " + " · ".join(f"{r['location_name']} {vn(r['total_precip_mm'])} mm" for r in top[:3])],
          size=12, color=WHITE, space=1, font=MONO, align=PP_ALIGN.LEFT)
    notes(s[5], "Chọn Parquet vì lưu theo cột và nén, cùng dữ liệu nhỏ hơn CSV khoảng 93%. Partition theo tỉnh vì câu hỏi "
                "luôn lọc theo tỉnh; nhóm đã thử thêm partition theo năm nhưng ra 340 file nhỏ và chậm hơn. Phần demo "
                "chạy demo.py trên bộ dữ liệu nhỏ, sau đó gọi API trên dữ liệu thật.")

    # 7. Benchmark
    write(shape(s[6], "TextBox 5"), ["Bước làm sạch clean.py trên toàn bộ dữ liệu, 5 lần mỗi phiên bản chạy xen kẽ, "
                                     "cùng máy, local[8]"], size=14, color=MUTED)
    write(shape(s[6], "TextBox 8"), [f"commit 2d75def: trung vị {vn(b_med)} s; 49 job, 15 stage có Window, "
                                     f"shuffle read {vn(e01['baseline']['shuffle_read_mb']['median'])} MB"])
    write(shape(s[6], "TextBox 11"), [f"commit 5701d22: persist DataFrame clean dùng cho 3 action → 38 job, 12 stage "
                                      f"Window, shuffle read {vn(e01['after']['shuffle_read_mb']['median'])} MB"])
    write(shape(s[6], "TextBox 14"), [f"{vn(b_med)} → {vn(a_med)} s: nhanh {vn(e01['speedup_x'], 2)}×, giảm "
                                      f"{vn(e01['speedup_pct'])}%; output giống từng dòng. Serving: Gold nhanh "
                                      f"{vn(sp['gold_spark'])}×, API {vn(sp['gold_api'], 0)}×"])
    br, ar = e01["baseline"]["wall_s_runs"], e01["after"]["wall_s_runs"]
    rows = [["giây", *[f"lần {i}" for i in range(1, 6)], "trung vị"],
            ["baseline", *[vn(v) for v in br], vn(b_med)],
            ["persist", *[vn(v) for v in ar], vn(a_med)]]
    table(s[6], 0.68, 5.5, 11.95, 1.15, rows, col_w=[2.15] + [1.55] * 5 + [2.05], size=12, name="E01 runs")
    notes(s[6], "Baseline và bản tối ưu chỉ khác một thay đổi: persist DataFrame clean vì nó được ba action dùng lại. "
                "Mỗi phiên bản đo 5 lần, chạy xen kẽ. Lần 1 và lần 5 của bản tối ưu chậm vì lúc đó server dùng chung "
                "tải cao, nên nhóm báo trung vị. Speedup 1,58 lần, output giống hệt. Kết quả này chỉ đúng cho máy này, "
                "không suy ra cho cluster.")

    # 8. Kiểm thử
    write(shape(s[7], "TextBox 5"), [f"Fixture 3 tỉnh có chèn 8 lỗi, kết quả mong đợi tính bằng Python thuần; "
                                     f"chạy ở commit {commit}"], size=14, color=MUTED)
    write(shape(s[7], "TextBox 8"), [f"Gold lệch oracle 0 ô; 1 trùng → rejects, 7 giờ bù, 3 ngoài ngưỡng; "
                                     f"{vn(fx['input'], 0)} = {vn(fx['accepted'], 0)} + {fx['rejected']}, Σ mưa Silver = Gold"])
    write(shape(s[7], "TextBox 11"), ["Chạy lại: hash giống hệt; thiếu input, Bronze bị sửa, năm sai, Silver hỏng → "
                                      "mã ≠ 0, bảng cũ giữ nguyên; chép lại input → phục hồi"])
    write(shape(s[7], "TextBox 14"), ["run.json mỗi lần chạy (run_id, commit, snapshot, số dòng, thời gian, lỗi); "
                                      "/api/status: độ mới Gold, p50/p95. Không có test FAIL"])
    for i, r in enumerate(tests):
        x = 0.68 + i * (1.105 + 0.1)
        ok = r["status"] == "PASS"
        b = box(s[7], x, 5.55, 1.105, 1.0, fill=TEAL if ok else RGBColor(0xB4, 0x23, 0x18),
                shape_type=MSO_SHAPE.ROUNDED_RECTANGLE, name=f"Test {r['test_id']}")
        b.adjustments[0] = 0.12
        write(b, [[(r["test_id"], True)], [(r["status"], False)]], size=13, color=WHITE, space=0, align=PP_ALIGN.CENTER)
    notes(s[7], "Kết quả mong đợi không lấy từ Spark mà tính bằng một chương trình Python thuần, nên phép so là độc lập. "
                "Mỗi test chạy run_pipeline.py như người dùng, trong thư mục tạm. Trên dữ liệu thật có thêm F01 đến F04. "
                "Tất cả đều PASS; việc còn mở như chạy lại trên Windows được ghi trong issue log.")

    # 9. Kết quả: thu hẹp các dòng, thêm biểu đồ bên phải
    write(shape(s[8], "TextBox 5"), ["Gold trả lời các câu hỏi theo tháng; biểu đồ: tháng 9/2024 (bão Yagi), đọc từ Gold"],
          size=14, color=MUTED)
    rows9 = [("Rectangle 6", "TextBox 7", "TextBox 8"), ("Rectangle 9", "TextBox 10", "TextBox 11"),
             ("Rectangle 12", "TextBox 13", "TextBox 14")]
    for i, (rect, lab, val) in enumerate(rows9):
        y = 2.62 + i * 1.36
        r, l, v = shape(s[8], rect), shape(s[8], lab), shape(s[8], val)
        r.top, r.width, r.height = Inches(y), Inches(7.25), Inches(1.24)
        l.top, l.width = Inches(y + 0.12), Inches(1.6)
        v.left, v.top, v.width = Inches(2.45), Inches(y + 0.12), Inches(5.3)
    write(shape(s[8], "TextBox 8"), ["Lũ miền Trung 10/2020: Hà Tĩnh 865 mm trong 3 ngày; năm 2024, 2019 nóng nhất "
                                     "10 năm; API trả lời trong 12 ms"])
    write(shape(s[8], "TextBox 11"), ["ERA5 ô lưới 28 km, thấp hơn số đo trạm; 10 năm ngắn để kết luận xu hướng; "
                                      "Spark local 1 máy dùng chung"])
    write(shape(s[8], "TextBox 14"), ["×100: nghẽn đầu tiên là tải API → tải song song/ERA5 trực tiếp; cluster + S3; "
                                      "bỏ toPandas; serving qua PostgreSQL"])
    cd = CategoryChartData()
    cd.categories = [r["location_name"] for r in reversed(top)]
    cd.add_series("mm", [r["total_precip_mm"] for r in reversed(top)])
    gf = s[8].shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(8.2), Inches(2.62), Inches(4.43), Inches(4.0), cd)
    gf.name = "Rain chart"
    ch = gf.chart
    ch.has_legend = False
    ch.has_title = True
    ch.chart_title.text_frame.text = "Tổng mưa tháng 9/2024 (mm)"
    tr = ch.chart_title.text_frame.paragraphs[0].runs[0]
    tr.font.size, tr.font.bold, tr.font.color.rgb, tr.font.name = Pt(13), True, INK, FONT
    pl = ch.plots[0]
    pl.gap_width = 60
    pl.has_data_labels = True
    dl = pl.data_labels
    dl.number_format, dl.number_format_is_linked = "#,##0.0", False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END
    dl.font.size, dl.font.color.rgb, dl.font.name = Pt(11), INK, FONT
    ser = pl.series[0]
    ser.format.fill.solid()
    ser.format.fill.fore_color.rgb = TEAL
    va = ch.value_axis
    va.visible = False
    va.has_major_gridlines = False
    va.maximum_scale = max(r["total_precip_mm"] for r in top) * 1.25
    ca = ch.category_axis
    ca.tick_labels.font.size, ca.tick_labels.font.color.rgb, ca.tick_labels.font.name = Pt(11), INK, FONT
    ca.format.line.color.rgb = LINE
    notes(s[8], "Người dùng nhận được bảng tỉnh theo tháng đã kiểm chứng và API trả lời trong vài chục mili giây. "
                "Ví dụ tháng 9/2024, bão Yagi, Ninh Bình mưa nhiều nhất. Giới hạn: ERA5 là dữ liệu ô lưới, 10 năm "
                "chưa đủ để nói về xu hướng, Spark chạy local. Nếu dữ liệu tăng 100 lần, chỗ nghẽn đầu tiên là tải "
                "dữ liệu từ API miễn phí, sau đó là shuffle ở bước làm sạch.")

    # 10. Đóng góp
    write(shape(s[9], "TextBox 5"), ["Minh chứng lấy từ lịch sử git (git log --all); mỗi thành viên tự trình bày phần mình"],
          size=14, color=MUTED)
    for name, label in (("TextBox 7", "Đậu Hà Văn"), ("TextBox 10", "Lê Trần Khánh Tùng"),
                        ("TextBox 13", "Thắng, Quân"), ("TextBox 16", "Kết luận")):
        write(shape(s[9], name), [label], size=16, color=TEAL, bold_first=True)
    write(shape(s[9], "TextBox 8"), ["Code pipeline ban đầu; đồ án 4 (E01), 5 (Gold, serving), 6 (run_pipeline, T01–T06), "
                                     "7 (demo, báo cáo); commit a2a4a59, 5701d22, f50973f, f1b002f"], size=13)
    write(shape(s[9], "TextBox 11"), ["Tạo repo; checkpoint 3: kiểm số dòng sau join, chạy trên Windows không cần "
                                      "winutils; commit 2aa35ad, f200de2; tests/test_portability.py"], size=13)
    write(shape(s[9], "TextBox 14"), [CONTRIB_OTHERS], size=13)
    write(shape(s[9], "TextBox 17"), [f"Chạy được (1 lệnh, {vn(rec['elapsed_s'])} s) – Chạy đúng (oracle, đối soát, rerun) – "
                                      "Bàn giao được (README, demo.py, issue log). Trạng thái: CONDITIONAL"], size=13)
    notes(s[9], "Minh chứng đóng góp lấy từ lịch sử commit. Nhóm tự đánh giá CONDITIONAL vì hướng dẫn chưa được chạy lại "
                "từ đầu trên Windows; việc này, cùng các việc còn mở khác, có người phụ trách và test xác nhận trong "
                "issue log.")

    prs.save(sys.argv[2])
    print("saved", sys.argv[2])


CONTRIB_OTHERS = ("Thắng: I04 (exact_avg cho advanced.py); Quân: I09 (đo lại benchmark trên máy riêng). "
                  "Chưa có commit trong repo, tự trình bày phần việc khi bảo vệ")

if __name__ == "__main__":
    main()
