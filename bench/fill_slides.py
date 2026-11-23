"""Điền số liệu đồ án 4 vào mẫu slide Checkpoint 4 của thầy (giữ nguyên thiết kế mẫu)

    python bench/fill_slides.py <mẫu.pptx> reports/checkpoint4_slides.pptx
"""
import copy
import json
import sys
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.enum.chart import XL_CHART_TYPE, XL_LEGEND_POSITION
from pptx.dml.color import RGBColor
from pptx.util import Emu, Pt

ROOT = Path(__file__).resolve().parent.parent
S = json.loads((ROOT / "reports" / "benchmark_summary.json").read_text(encoding="utf-8"))
B, A = S["baseline"], S["after"]


def vn(x, d=1):
    """Số kiểu Việt Nam: 1.355,6"""
    s = f"{x:,.{d}f}"
    return s.replace(",", "X").replace(".", ",").replace("X", ".")


def shape(slide, name):
    return next(s for s in slide.shapes if s.name == name)


def set_lines(sh, lines):
    """Thay nội dung ô chữ, giữ định dạng đoạn/run đầu tiên của mẫu.

    Mỗi dòng là str, hoặc list các (text, bold) để in đậm nhãn đầu dòng."""
    txb = sh.text_frame._txBody
    paras = txb.findall("{http://schemas.openxmlformats.org/drawingml/2006/main}p")
    proto = copy.deepcopy(paras[0])
    for p in paras:
        txb.remove(p)
    ns = "{http://schemas.openxmlformats.org/drawingml/2006/main}"
    run_proto = copy.deepcopy(proto.find(ns + "r"))
    for line in lines:
        p = copy.deepcopy(proto)
        for r in p.findall(ns + "r"):
            p.remove(r)
        runs = [(line, None)] if isinstance(line, str) else line
        end = p.find(ns + "endParaRPr")
        for text, bold in runs:
            r = copy.deepcopy(run_proto)
            r.find(ns + "t").text = text
            if bold is not None:
                r.find(ns + "rPr").set("b", "1" if bold else "0")
            if end is not None:
                end.addprevious(r)
            else:
                p.append(r)
        txb.append(p)


def label(name, value):
    return [(name + " ", True), (value, False)]


def main():
    prs = Presentation(sys.argv[1])
    s1, s2, s3, s4, s5, s6 = prs.slides

    # Bìa
    set_lines(shape(s1, "Text 2"), [
        "Nhóm: Thắng, Quân, Tùng, Văn   •   Baseline: 2d75def   •   Optimized: 5701d22"])
    set_lines(shape(s1, "Text 4"), ["MEDIAN RUNTIME", f"{vn(B['wall_s']['median'])} s → {vn(A['wall_s']['median'])} s"])
    set_lines(shape(s1, "Text 6"), ["SPEEDUP", f"−{vn(S['speedup_pct'])} % ({vn(S['speedup_x'], 2)}×)"])
    set_lines(shape(s1, "Text 8"), ["CORRECTNESS", "PASS (6/6 assertions)"])

    # 01 Baseline
    set_lines(shape(s2, "Text 4"), [
        label("Workload:", "python pipeline/clean.py (bước tốn nhất)"),
        label("Dataset:", "Open-Meteo ERA5, 340 file json.gz, 32 MB nén / 184 MB JSON"),
        label("Rows:", "2.980.848 bản ghi giờ (34 tỉnh × 2016-2025)"),
        label("Input:", "data/raw/<ID>/<ID>_<năm>.json.gz"),
        label("Output:", "data/clean/hourly (Parquet, partition location_id/year) + data/results/quality_report"),
        label("Steps:", "đọc JSON → explode → khử trùng → join lưới giờ → check ngưỡng → nội suy (window) → join dimension → ghi"),
    ])
    set_lines(shape(s2, "Text 7"), [
        label("Spark:", "4.0.1, Python 3.12.5, Java 17"),
        label("Master:", "local[8], 1 driver (không cluster)"),
        label("Cores / memory:", "8 luồng / driver 8g trên server 80 luồng dùng chung"),
        label("Configs:", "shuffle.partitions = 32, AQE bật (mặc định), raw đã cache()"),
        label("Commit:", "2d75def, tag cp4-baseline"),
        label("Đo bằng:", "bench/clean_bench.py, Spark event log, chạy xen kẽ với bản after"),
    ])
    runs = " / ".join(vn(x) for x in B["wall_s_runs"])
    set_lines(shape(s2, "Text 10"), [
        label("1 warm-up +", "5 lần đo (s):"),
        runs,
        label("Median runtime:", f"{vn(B['wall_s']['median'])} s"),
        label("Rows out:", "2.980.848"),
        label("Business metrics:", "tổng mưa 698.682,7 mm; tổng nhiệt độ 76.182.245,6; 34 địa điểm; 0 giờ thiếu"),
        label("Executor time:", f"{vn(B['executor_run_s']['median'])} s; shuffle read {vn(B['shuffle_read_mb']['median'])} MB"),
    ])
    set_lines(shape(s2, "Text 11"), [
        "Evidence: reports/benchmark.csv, benchmark_summary.json, explain-before.txt"])

    # 02 Bottleneck evidence
    set_lines(shape(s3, "Text 4"), [
        "• Stage có toán tử Window chiếm 417,7 / 545,6 s executor time (77%)",
        "• Chuỗi window nội suy chạy lại ở cả 3 action, mỗi lần 17–32 s",
        "• Lý do: DataFrame clean không persist nhưng được 3 action dùng:",
        "   1. quality.toPandas()",
        "   2. ghi data/clean/hourly",
        "   3. ghi quality_report",
        "• Spill = 0; max task gần như không đổi sau tối ưu → không phải skew",
    ])
    set_lines(shape(s3, "Text 7"), [
        "Thời gian stage theo action (baseline, lần 3):",
        "• toPandas: 35,9 s (window 31,7 s)",
        "• ghi hourly: 29,7 s (window 17,6 s)",
        "• ghi quality: 31,9 s (window 28,9 s)",
        "Nguồn: event log, reports/explain-before.txt",
    ])
    set_lines(shape(s3, "Text 10"), [
        "“Chúng tôi cho rằng bước clean chậm vì chuỗi 4 biến × 2 chiều window nội suy (cộng khử trùng) bị Spark tính lại "
        "cho cả 3 action, do DataFrame clean không được persist.”",
        "",
        "Đây là lỗi tính lặp (repeated computation), không phải shuffle hay skew.",
    ])
    # biểu đồ: thời gian các stage Window nặng theo từng action, baseline vs after
    box = shape(s3, "Text 7")
    data = CategoryChartData()
    data.categories = ["toPandas", "ghi hourly", "ghi quality"]
    data.add_series("Baseline", (35.9, 29.7, 31.9))
    data.add_series("After", (36.8, 6.7, 1.6))
    gf = s3.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, box.left, Emu(box.top + Emu(1450000)),
                             box.width, Emu(1250000), data)
    ch = gf.chart
    ch.has_legend = True
    ch.legend.position = XL_LEGEND_POSITION.TOP
    ch.legend.include_in_layout = False
    ch.legend.font.size = Pt(8)
    ch.plots[0].has_data_labels = True
    ch.plots[0].data_labels.font.size = Pt(7)
    ch.plots[0].data_labels.number_format = '0.0" s"'
    ch.plots[0].data_labels.number_format_is_linked = False
    ch.category_axis.tick_labels.font.size = Pt(8)
    ch.value_axis.visible = False
    ch.value_axis.has_major_gridlines = False
    for ser, color in zip(ch.series, ("9AA5B1", "1D9C8F")):
        ser.format.fill.solid()
        ser.format.fill.fore_color.rgb = RGBColor.from_string(color)
    gf.name = "Chart stage window"

    # 03 Hypothesis & change
    set_lines(shape(s4, "Text 4"), [
        "Nếu bước clean chậm vì chuỗi window nội suy bị tính lại cho 3 action, thì khi persist clean một lần, "
        "chúng tôi kỳ vọng số lượt stage window nặng giảm 3 → 1, shuffle read giảm khoảng 2/3 và runtime giảm khoảng 1/3, "
        "trong khi số dòng, tổng nhiệt độ, tổng mưa và bảng chất lượng giữ nguyên."])
    set_lines(shape(s4, "Text 7"), [
        label("Code changed:", "pipeline/clean.py, hàm main()"),
        label("Before:", "q = quality.toPandas() ngay sau build_clean"),
        label("After:", "clean = clean.persist(StorageLevel.MEMORY_AND_DISK) trước toPandas; clean.unpersist() cuối hàm"),
        label("Commit:", "5701d22 (cp4-optimized), 4 dòng"),
    ])
    set_lines(shape(s4, "Text 10"), [
        "• Stage window nặng chỉ chạy 1 lần (lúc tạo cache)",
        "• 2 action sau đọc InMemoryTableScan, mỗi lần ~1 s",
        "• Shuffle read giảm, số job giảm",
        "• Runtime kỳ vọng giảm khoảng 1/3",
    ])
    set_lines(shape(s4, "Text 13"), [
        "Cùng input (340 file), local[8], driver 8g, shuffle.partitions = 32, cùng máy. Baseline và after chạy xen kẽ, "
        "mỗi bên ở đúng commit của mình (git worktree), 1 warm-up + 5 lần đo."])

    # 04 Before / After
    def pct(b, a):
        return f"−{vn(100 * (b - a) / b)} %"
    rows = {
        "Text 13": vn(B["wall_s"]["median"]) + " s", "Text 15": vn(A["wall_s"]["median"]) + " s",
        "Text 17": pct(B["wall_s"]["median"], A["wall_s"]["median"]),
        "Text 21": f"{vn(B['shuffle_read_mb']['median'])} / {vn(B['shuffle_write_mb']['median'])} MB",
        "Text 23": f"{vn(A['shuffle_read_mb']['median'])} / {vn(A['shuffle_write_mb']['median'])} MB",
        "Text 25": f"{pct(B['shuffle_read_mb']['median'], A['shuffle_read_mb']['median'])} / "
                   f"{pct(B['shuffle_write_mb']['median'], A['shuffle_write_mb']['median'])}",
        "Text 29": f"{vn(B['max_task_s']['median'], 2)} s", "Text 31": f"{vn(A['max_task_s']['median'], 2)} s",
        "Text 33": "≈ (không skew)",
        "Text 37": "2.980.848", "Text 39": "2.980.848", "Text 41": "0",
        "Text 45": "698.682,7 mm", "Text 47": "698.682,7 mm", "Text 49": "0",
    }
    for name, value in rows.items():
        set_lines(shape(s5, name), [value])
    set_lines(shape(s5, "Text 43"), ["Tổng lượng mưa"])
    set_lines(shape(s5, "Text 1"), [
        f"Median 5 lần, chạy xen kẽ. Executor time {vn(B['executor_run_s']['median'])} → "
        f"{vn(A['executor_run_s']['median'])} s; 49 → 38 job. Từng cặp theo thứ tự: +1,1 / −45,3 / −42,6 / −37,0 / −21,9 % "
        "(cặp 1: load server tăng 20 → 92,6)"])

    # 05-06 Correctness & decision
    set_lines(shape(s6, "Text 4"), [
        "So output 2 commit bằng pandas (không qua Spark):",
        "• row counts: 2.980.848 = 2.980.848 PASS",
        "• 340 nhóm (location, year) PASS",
        "• key metrics: tổng mưa, tổng nhiệt độ, giờ thiếu, null PASS",
        "• schema 26 + 2 cột PASS",
        "• từng dòng giống nhau + quality_report PASS",
    ])
    set_lines(shape(s6, "Text 7"), [
        [("KEEP", True)],
        "Runtime median −36,8 %. Metric không phụ thuộc tải máy cũng đổi đúng giả thuyết: shuffle read −59 %, "
        "49 → 38 job, chỉ 1 lượt window. Output không đổi.",
    ])
    set_lines(shape(s6, "Text 10"), [
        "Server dùng chung, load 16,7–100,7 → runtime dao động lớn (34 % / 69 %). Local mode 1 máy, ~3 triệu dòng. "
        "Data 10× thì cache tràn ra đĩa, cần đo lại spill.",
    ])
    set_lines(shape(s6, "Text 13"), [
        "Thử E02 (persist dedup) hoặc E03 (ghi lại bảng pandas thay vì action Spark thứ 3), mỗi lần 1 thay đổi. "
        "Buổi 11: chọn storage format / Data Lake cho output."])

    # biểu đồ 5 lần chạy dưới bảng before/after: thấy được độ dao động, không chỉ median
    last = shape(s5, "Text 45")
    left = shape(s5, "Text 3").left
    right = shape(s5, "Text 49")
    runs_data = CategoryChartData()
    runs_data.categories = [f"Lần {i}" for i in range(1, len(B["wall_s_runs"]) + 1)]
    runs_data.add_series("Baseline (s)", B["wall_s_runs"])
    runs_data.add_series("After (s)", A["wall_s_runs"])
    top = last.top + last.height + Emu(260000)
    gf = s5.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, left - Emu(100000), top,
                             right.left + right.width - left + Emu(100000), Emu(1380000), runs_data)
    ch = gf.chart
    ch.has_title = True
    ch.chart_title.text_frame.text = "Từng lần chạy (s) – chạy xen kẽ, lần 1 và 5 trùng lúc server tải cao"
    ch.chart_title.text_frame.paragraphs[0].runs[0].font.size = Pt(9)
    ch.chart_title.text_frame.paragraphs[0].runs[0].font.bold = False
    ch.has_legend = True
    ch.legend.position = XL_LEGEND_POSITION.RIGHT
    ch.legend.include_in_layout = False
    ch.legend.font.size = Pt(8)
    ch.plots[0].has_data_labels = True
    ch.plots[0].data_labels.font.size = Pt(7)
    ch.plots[0].data_labels.number_format = '0.0'
    ch.plots[0].data_labels.number_format_is_linked = False
    ch.category_axis.tick_labels.font.size = Pt(8)
    ch.value_axis.visible = False
    ch.value_axis.has_major_gridlines = False
    for ser, color in zip(ch.series, ("9AA5B1", "1D9C8F")):
        ser.format.fill.solid()
        ser.format.fill.fore_color.rgb = RGBColor.from_string(color)
    gf.name = "Chart runs"

    # lời nói cho từng slide, tổng khoảng 4 phút (giới hạn pitch của buổi 10)
    notes = [
        "Đồ án 4 của nhóm tối ưu bước làm sạch dữ liệu, bước chạy lâu nhất của pipeline. Kết quả: median từ 128,4 giây "
        "xuống 81,2 giây, nhanh hơn khoảng 37%, và output giống baseline từng dòng. Baseline và bản tối ưu đều có tag trên Git. "
        "(khoảng 20 giây)",
        "Baseline: chạy clean.py trên 340 file JSON gốc, gần 3 triệu bản ghi giờ, Spark 4.0.1 local 8 luồng, driver 8 GB, "
        "32 shuffle partition. Nhóm chạy 1 lần warm-up rồi đo 5 lần, median 128,4 giây. Số đo lấy từ Spark event log, "
        "không sửa code pipeline để đo. Mọi lần chạy đều ở trong benchmark.csv, kèm load của server. (khoảng 40 giây)",
        "Bằng chứng: các stage có toán tử Window chiếm 77% thời gian executor. Khi nối stage với từng action trong event log, "
        "nhóm thấy cả 3 action là toPandas bảng chất lượng, ghi hourly và ghi quality_report đều chạy lại toàn bộ chuỗi window "
        "nội suy, mỗi lần 30 đến 36 giây. Spill bằng 0, max task không lệch nhiều nên không phải skew. Vấn đề là tính lặp, "
        "vì DataFrame clean không được persist. (khoảng 45 giây)",
        "Giả thuyết viết trước khi chạy: nếu persist clean một lần thì chuỗi window chỉ chạy 1 lần, shuffle và runtime phải giảm, "
        "còn output giữ nguyên. Thay đổi chỉ có 4 dòng: persist MEMORY_AND_DISK và unpersist cuối hàm. Input, tài nguyên và "
        "config giữ nguyên; baseline và bản tối ưu chạy xen kẽ trên cùng máy. (khoảng 35 giây)",
        "Kết quả: median giảm 36,8%, shuffle read giảm 59%, số job từ 49 xuống 38. Đúng tín hiệu kỳ vọng: ghi hourly từ "
        "29,7 xuống 6,7 giây, ghi quality từ 31,9 xuống 1,6 giây vì đọc lại cache. Biểu đồ cho thấy lần 1 và lần 5 bị chậm do "
        "server dùng chung lên tải cao, nhóm vẫn giữ các lần đó và báo median. (khoảng 45 giây)",
        "Correctness: so output 2 commit bằng pandas, không qua Spark: số dòng, 340 nhóm địa điểm-năm, tổng mưa, tổng nhiệt độ, "
        "schema và từng dòng đều giống nhau. Quyết định KEEP. Hạn chế: máy dùng chung nên runtime dao động, và nếu dữ liệu lớn "
        "gấp 10 lần thì cache sẽ tràn ra đĩa, cần đo lại. Bước tiếp theo là thử persist bước khử trùng, mỗi lần một thay đổi. "
        "(khoảng 40 giây)",
    ]
    for slide, text in zip(prs.slides, notes):
        slide.notes_slide.notes_text_frame.text = text

    prs.save(sys.argv[2])
    print("saved", sys.argv[2])


if __name__ == "__main__":
    main()
