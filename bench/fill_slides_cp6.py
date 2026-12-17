"""Điền 6 slide Checkpoint 6 vào mẫu của thầy, số liệu đọc từ reports/cp6

    pip install python-pptx
    python bench/fill_slides_cp6.py <mẫu.pptx> reports/checkpoint6_slides.pptx
"""
import csv
import json
import sys
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.util import Pt

ROOT = Path(__file__).resolve().parent.parent
R = ROOT / "reports" / "cp6"
INK, MUTED, TEAL = RGBColor(0x21, 0x35, 0x47), RGBColor(0x52, 0x67, 0x7B), RGBColor(0x08, 0x7F, 0x8C)
FONT = "Aptos"


def load(name):
    return json.loads((R / name).read_text(encoding="utf-8"))


def results(name):
    with (R / name).open(encoding="utf-8-sig") as f:
        return {r["test_id"]: r for r in csv.DictReader(f)}


def vn(x, d=1):
    return f"{x:,.{d}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def shape(slide, name):
    return next(s for s in slide.shapes if s.name == name)


def write(sh, lines, size=12, color=INK, space=2):
    """Mỗi dòng là str hoặc list (text, đậm)"""
    tf = sh.text_frame
    tf.clear()
    tf.word_wrap = True
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(space)
        for text, bold in ([(line, False)] if isinstance(line, str) else line):
            r = p.add_run()
            r.text = text
            r.font.size = Pt(size)
            r.font.bold = bold
            r.font.name = FONT
            r.font.color.rgb = color


def notes(slide, text):
    slide.notes_slide.notes_text_frame.text = text


def main():
    prs = Presentation(sys.argv[1])
    s1, s2, s3, s4, s5, s6 = prs.slides
    rec = load("full/f01_run_record.json")
    sv = load("full/f01_serving.json")
    q = load("full/f01_quality.json")
    cs = load("full/f01_clean_stats.json")
    bm = load("benchmark_summary.json")
    fx = load("e2e/fingerprints.json")
    t = results("test-results.csv")
    f = results("test-results-full.csv")
    commit = rec["commit"]
    steps = {s["step"]: s for s in rec["steps"]}
    n_pass = sum(r["status"] == "PASS" for r in t.values())
    f_pass = sum(r["status"] == "PASS" for r in f.values())
    med, sp = bm["median_s"], bm["speedup_vs_silver"]
    top = sv["rows"]
    rec_fx = fx["reconciliation"]

    # 1. Kiến trúc
    write(shape(s1, "TextBox 4"), [f"Thời tiết Việt Nam theo giờ (Open-Meteo ERA5)  |  Thắng, Quân, Tùng, Văn  |  "
                                   f"nhánh checkpoint-6, commit {commit}"], size=14, color=MUTED)
    write(shape(s1, "TextBox 9"), [
        [("Open-Meteo Archive API (ERA5), 34 tỉnh × 2016–2025. ", False), ("ingest.py", True),
         (" lưu 340 file JSON.gz gốc + manifest (sha256, số dòng).", False)],
        f"Snapshot {sv['snapshot_id']}, {vn(cs['raw_rows'], 0)} dòng; tải 1 lần, sau đó chạy offline."])
    write(shape(s1, "TextBox 12"), [
        [("PySpark 4.0.1 local[8]: ", True), ("clean.py", True), (" (R1–R6) → Silver Parquet theo tỉnh + rejects; ", False),
         ("analysis.py", True), (" → bảng câu 1–3; ", False), ("storage.py", True), (" → Gold tỉnh × tháng.", False)],
        "Ghi vào thư mục .staging, kiểm tra đạt mới thay bảng cũ."])
    write(shape(s1, "TextBox 15"), [
        [("Spark SQL", True), (" view gold_monthly_climate; ", False), ("FastAPI", True),
         (" /api/gold/top-rain (đọc Gold), /api/status, /api/health; web 7 tab.", False)],
        "Người dùng: người cần số liệu mưa/nhiệt theo tỉnh, theo tháng (vd tháng bão lũ)."])
    write(shape(s1, "TextBox 18"), [
        [("Batch", True), (": dữ liệu lịch sử, câu hỏi theo tháng/năm, không cần realtime nên không dùng Kafka.", False)],
        "Giới hạn: Spark local 1 máy; cập nhật dữ liệu thủ công theo năm."])
    notes(s1, "Đây là các thành phần đã chạy thật, không có phần nào chỉ nằm trên giấy. Dữ liệu đi từ API Open-Meteo "
              "vào tầng Bronze là các file JSON gốc có sha256 trong manifest. clean.py kiểm sha256 trước rồi mới làm sạch "
              "ra Silver; storage.py dựng Gold theo tỉnh và tháng; web đọc Gold để trả lời câu hỏi 'tháng X tỉnh nào mưa "
              "nhiều nhất'. Nhóm chọn batch vì dữ liệu là lịch sử và câu hỏi theo tháng, streaming không mang lại gì thêm.")

    # 2. End-to-end
    write(shape(s2, "TextBox 4"), [f"Lần chạy thật trên dữ liệu đầy đủ, run_id {rec['run_id']} (log trong reports/cp6/full)"],
          size=14, color=MUTED)
    write(shape(s2, "TextBox 9"), [
        [("python run_pipeline.py --skip-ingest --only clean analysis storage", True)],
        f"local[{rec['config']['spark_threads']}], driver {rec['config']['spark_driver_memory']}; {rec['status']} sau "
        f"{vn(rec['elapsed_s'])} s (clean {vn(steps['clean']['elapsed_s'])} · analysis {vn(steps['analysis']['elapsed_s'])}"
        f" · storage {vn(steps['storage']['elapsed_s'])} s)"])
    write(shape(s2, "TextBox 12"), [
        f"340 file JSON.gz (32 MB), {vn(cs['raw_rows'], 0)} dòng, 34 tỉnh × 10 năm",
        f"Snapshot {sv['snapshot_id']}: sha256 của cả 340 file khớp manifest (B1)"])
    write(shape(s2, "TextBox 15"), [
        f"Silver {vn(cs['clean_rows'], 0)} dòng, {cs['rejected_rows']} reject; Gold 4.080 dòng; quality gate "
        f"{sum(v['passed'] for v in q.values() if isinstance(v, dict))}/9 PASS",
        "Top mưa 9/2024: " + " · ".join(f"{r['location_name']} {vn(r['total_precip_mm'])}" for r in top[:4]) + " mm"])
    write(shape(s2, "TextBox 18"), [
        "data/logs/<run_id>/run.json (số dòng, thời gian, trạng thái từng bước)",
        "reports/cp6/full/f01_*.json; GET /api/gold/top-rain?year=2024&month=9&n=5"])
    notes(s2, "Một lệnh chạy cả đường Bronze, Silver, Gold đến serving. run_pipeline.py kiểm Python, Java, PySpark và sha256 "
              "dữ liệu gốc trước, sai thì dừng với mã 2. Mỗi lần chạy có run_id, log từng bước ghi số dòng vào, số dòng "
              "nhận, bị loại, thời gian và trạng thái. Kết quả nghiệp vụ: tháng 9/2024 (bão Yagi) Ninh Bình mưa nhiều nhất. "
              "Khi demo có thể chạy lại lệnh này hoặc gọi API.")

    # 3. Kiểm thử
    write(shape(s3, "TextBox 4"), [f"Fixture 3 tỉnh × 2020 có chèn 8 lỗi, chạy trong thư mục tạm: {n_pass}/6 PASS; "
                                   f"dữ liệu thật F01–F04: {f_pass}/4 PASS"], size=14, color=MUTED)
    write(shape(s3, "TextBox 9"), [
        [("T01 PASS: ", True), (f"Gold 36 dòng khớp oracle Python thuần, lệch 0 ô; top 10/2020 Huế 1.282,9 mm.", False)],
        [("T02 PASS: ", True), ("1 dòng trùng → rejects, 7 giờ thiếu được bù, 3 giá trị ngoài ngưỡng, 5 dòng nội suy.", False)]],
          size=11)
    write(shape(s3, "TextBox 12"), [
        [("T03 PASS: ", True), (f"{vn(rec_fx['input'], 0)} = {vn(rec_fx['accepted'], 0)} + {rec_fx['rejected']}; "
                                f"Σ mưa Silver = Gold = {vn(rec_fx['precip_gold'], 0)} (0,1 mm).", False)],
        [("T04 PASS: ", True), ("chạy lại, Silver/Gold/bảng câu 1–2 giống hệt (hash), không nhân đôi.", False)]],
          size=11)
    write(shape(s3, "TextBox 15"), [
        [("T05 PASS: ", True), ("thiếu input (mã 2), Bronze bị sửa, năm sai, Silver mất 1 tỉnh → mã ≠ 0, bảng cũ giữ nguyên.",
                                False)],
        [("T06 PASS: ", True), ("chép lại input, chạy lại → giống hệt run1, không còn thư mục tạm.", False)]], size=11)
    write(shape(s3, "TextBox 18"), [
        "reports/cp6/test-results.csv, test-results-full.csv; log từng test trong reports/cp6/e2e/",
        "Chạy lại: python tests/run_t01_t06.py (≈ 5 phút); pytest: 28 passed, 1 skipped (Windows)"], size=11)
    notes(s3, "Kết quả mong đợi không lấy từ Spark mà tính bằng một chương trình Python thuần cài lại các quy tắc làm sạch, "
              "nên so sánh là độc lập. Fixture lấy 3 file thật năm 2020 rồi chèn 8 lỗi: trùng, mất giờ, giá trị 99 độ, "
              "mưa âm, độ ẩm 120 phần trăm, null. Test lỗi chỉ làm trên bản sao trong thư mục tạm, không xóa dữ liệu thật. "
              "Trên dữ liệu thật chạy thêm F01 đến F04: đối soát và chạy lại đều đạt.")

    # 4. Benchmark và monitoring
    write(shape(s4, "TextBox 4"), [f"Câu hỏi serving: top 5 tỉnh mưa nhiều nhất của 1 tháng, {bm['rounds']} tháng khác nhau"],
          size=14, color=MUTED)
    write(shape(s4, "TextBox 9"), [
        f"Snapshot {bm['snapshot_id']}, Spark 4.0.1 local[8], cùng máy; 1 vòng warm-up bỏ đi rồi {bm['rounds']} vòng,",
        f"3 cách chạy xen kẽ trong mỗi vòng, không cache; máy dùng chung, load {vn(bm['load_before'], 0)}–"
        f"{vn(bm['load_after'], 0)}"], size=11)
    write(shape(s4, "TextBox 12"), [
        [("Silver (baseline) ", True), (f"{vn(med['silver_spark'], 2)} s → ", False), ("Gold Spark SQL ", True),
         (f"{vn(med['gold_spark'], 2)} s ({vn(sp['gold_spark'])}×) → ", False), ("API pandas ", True),
         (f"{vn(med['gold_api'] * 1000, 0)} ms ({vn(sp['gold_api'], 0)}×)", False)],
        f"Median {bm['rounds']} lần mỗi cách; cả {bm['rounds'] * 3} lần 3 cách cùng kết quả. Gold {vn(bm['input_size_mb']['gold'], 2)} MB "
        f"so với Silver {vn(bm['input_size_mb']['silver'])} MB"], size=11)
    write(shape(s4, "TextBox 15"), [
        "Run log mỗi lần chạy: thời gian từng bước, số dòng vào / nhận / loại, quality, lỗi; log thay home bằng ~",
        "/api/status: tuổi của Gold, tháng mới nhất, p50/p95 và số lỗi 5xx từng API; /api/health cho kiểm tra sống"],
          size=11)
    write(shape(s4, "TextBox 18"), [
        "reports/cp6/benchmark.csv (từng lần), benchmark_summary.json, plans/*.txt",
        "Đồ án 4 (giữ nguyên): persist trong clean.py 128,4 s → 81,2 s, output giống từng dòng"], size=11)
    notes(s4, "So 3 cách trả lời cùng một câu hỏi nghiệp vụ. Cách cũ tính lại từ Silver gần 3 triệu dòng mỗi lần hỏi; có Gold "
              "thì Spark chỉ đọc bảng 4.080 dòng, còn API dùng pandas đọc thẳng Gold có lọc nên chỉ mất khoảng 12 mili giây. "
              "Mỗi vòng hỏi một tháng khác và đổi thứ tự chạy để tải máy ảnh hưởng đều. Đây là server dùng chung nên chỉ "
              "nên đọc tỉ lệ, không nên đọc như hiệu năng production.")

    # 5. Readiness
    write(shape(s5, "TextBox 4"), ["Chạy được, chạy đúng, có hướng dẫn bàn giao; còn việc kiểm tra lại trên Windows"],
          size=14, color=MUTED)
    write(shape(s5, "TextBox 9"), [
        [("CONDITIONAL", True), (": E2E và test quan trọng đều đạt trên Linux; I07 (Windows) chưa chạy lại.", False)]],
          size=12)
    write(shape(s5, "TextBox 12"), [
        "Không có P0. P1 mở: I07 chưa chạy lại README trên Windows. Đã sửa 5 lỗi: I01–I03, I05, I06.",
        "P2 mở: I04 advanced.py còn trung bình double; I08 main chưa merge; I09 đo trên máy dùng chung"], size=11)
    write(shape(s5, "TextBox 15"), [
        "github.com/Riahihi/Big-data nhánh checkpoint-6; README hướng dẫn từng bước Linux/macOS/Windows",
        "Dữ liệu gốc 32 MB trong repo (không cần API); fixture tests/fixtures/mini; không có secrets"], size=11)
    write(shape(s5, "TextBox 18"), [
        "Tùng: làm lại bước 2–6 README trên Windows, xác nhận T01–T06 6/6 PASS – trước Buổi 15"], size=11)
    write(shape(s5, "TextBox 21"), [
        "--check → T01–T06 → pipeline thật → /api/gold/top-rain + /api/status; dự phòng: log và JSON đã lưu"], size=11)
    notes(s5, "Nhóm tự đánh giá CONDITIONAL chứ không READY vì hướng dẫn mới chỉ được chạy lại từ đầu trên Linux. Toàn bộ test "
              "quan trọng đạt và có bằng chứng. Issue log ghi rõ lỗi đã sửa, lỗi còn mở, người phụ trách và test để xác nhận.")

    # 6. Next action
    write(shape(s6, "TextBox 4"), ["Mỗi việc có người phụ trách, hạn và test xác nhận (reports/issue-log.md)"],
          size=14, color=MUTED)
    write(shape(s6, "TextBox 9"), [
        [("I07 (P1) Windows", True), (" – Tùng – trước Buổi 15 – làm lại README bước 2–6, T01–T06 6/6 PASS", False)]],
          size=12)
    write(shape(s6, "TextBox 12"), [
        [("I04", True), (" exact_avg cho advanced.py – Thắng – F04 so thêm hash a1, a5. ", False), ("I08", True),
         (" merge checkpoint-6 vào main – Tùng", False)]], size=12)
    write(shape(s6, "TextBox 15"), [
        "5 phút: bài toán → kiến trúc → chạy fixture và serving live → test, benchmark, giới hạn",
        "Dự phòng: log, JSON kết quả và slide này nếu máy demo không chạy được Spark"], size=11)
    write(shape(s6, "TextBox 18"), [
        "Chốt tag cp7 khi I07, I08 đóng; Quân chạy lại benchmark trên máy riêng (I09) và xác nhận số liệu"], size=11)
    notes(s6, "Ưu tiên việc ảnh hưởng tới khả năng người khác chạy được hệ thống: kiểm tra trên Windows và đưa code lên nhánh "
              "main. Sau đó mới tới các lỗi phụ. Mỗi việc đều có test để xác nhận đã xong.")

    prs.save(sys.argv[2])
    print("saved", sys.argv[2])


if __name__ == "__main__":
    main()
