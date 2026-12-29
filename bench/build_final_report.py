"""Tạo reports/final_report.docx từ reports/final_report.md, kèm 2 hình vẽ lại từ số liệu thật

    pip install python-docx
    python bench/build_final_report.py
    soffice --headless --convert-to pdf --outdir reports reports/final_report.docx   # nếu cần PDF

Chỉ hiểu phần markdown mà báo cáo dùng: tiêu đề #/##/###, đoạn văn, danh sách -, 1., bảng |, khối ```,
hình ![chú thích](đường dẫn), **đậm** và `code` trong dòng.
"""
import json
import re
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from docx import Document
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

ROOT = Path(__file__).resolve().parent.parent
REPORTS = ROOT / "reports"
FIG = REPORTS / "figures"
SRC = REPORTS / "final_report.md"
OUT = REPORTS / "final_report.docx"

INK, MUTED, TEAL, LINE = "102A43", "52677B", "087F8C", "D9E2EC"
FONT, MONO = "Arial", "Courier New"


# ---------- hình ----------
def architecture_figure(path):
    fig, ax = plt.subplots(figsize=(8.6, 4.4), dpi=220)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 52)
    ax.axis("off")
    boxes = [
        (0.5, "Open-Meteo", "API ERA5\ntheo giờ\n34 tỉnh, 10 năm", "#52677B"),
        (20.5, "Bronze", "json.gz gốc\nmanifest\n+ sha256", "#A76B45"),
        (40.5, "Silver", "Parquet\ntheo tỉnh\n+ rejects", "#5B7083"),
        (60.5, "Gold", "tỉnh x tháng\n4.080 dòng", "#B8860B"),
        (80.5, "Serving", "Spark SQL\nFastAPI, web\ntop-rain", "#087F8C"),
    ]
    for x, name, body, color in boxes:
        ax.add_patch(plt.Rectangle((x, 22), 17, 22, facecolor="white", edgecolor=color, linewidth=2))
        ax.add_patch(plt.Rectangle((x, 37), 17, 7, facecolor=color, edgecolor=color))
        ax.text(x + 8.5, 40.5, name, ha="center", va="center", color="white", fontsize=11, fontweight="bold")
        ax.text(x + 8.5, 29.5, body, ha="center", va="center", color="#102A43", fontsize=9, linespacing=1.35)
    for x, label in [(17.5, "ingest.py"), (37.5, "clean.py"), (57.5, "storage.py"), (77.5, "đọc Gold")]:
        ax.annotate("", xy=(x + 3, 33), xytext=(x, 33), arrowprops=dict(arrowstyle="-|>", color="#102A43", lw=1.5))
        ax.text(x + 1.5, 48, label, ha="center", va="center", fontsize=8.5, color="#52677B")
    checks = [(20.5, "kiểm sha256\ntrước Spark"), (40.5, "R1-R6, input =\naccepted + rejected"),
              (60.5, "quality gate\n9 kiểm tra"), (80.5, "/api/status\np50/p95, lỗi")]
    for x, text in checks:
        ax.text(x + 8.5, 15.5, text, ha="center", va="center", fontsize=8.5, color="#102A43", linespacing=1.3,
                bbox=dict(boxstyle="round,pad=0.35", facecolor="#EEF4F6", edgecolor="#D9E2EC"))
    ax.add_patch(plt.Rectangle((0.5, 0.5), 97, 8.5, facecolor="#F6F9FA", edgecolor="#087F8C", linewidth=1.2,
                               linestyle="--"))
    ax.text(49, 4.75, "run_pipeline.py: kiểm môi trường, run_id, log từng bước, mã thoát 0 / 2 / lỗi\n"
                      "ghi vào .staging, kiểm tra đạt mới thay bảng cũ (publish.py)",
            ha="center", va="center", fontsize=8.5, color="#102A43", linespacing=1.35)
    fig.savefig(path, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def e01_figure(path):
    s = json.loads((REPORTS / "benchmark_summary.json").read_text(encoding="utf-8"))
    base, after = s["baseline"]["wall_s_runs"], s["after"]["wall_s_runs"]
    fig, ax = plt.subplots(figsize=(8, 3.2), dpi=200)
    x = range(1, len(base) + 1)
    ax.bar([i - 0.2 for i in x], base, width=0.38, color="#9FB3C8", label="baseline (2d75def)")
    ax.bar([i + 0.2 for i in x], after, width=0.38, color="#087F8C", label="persist (5701d22)")
    for i, (b, a) in enumerate(zip(base, after), 1):
        ax.text(i - 0.2, b + 2, f"{b:.0f}", ha="center", fontsize=7.5, color="#52677B")
        ax.text(i + 0.2, a + 2, f"{a:.0f}", ha="center", fontsize=7.5, color="#087F8C")
    mb, ma = s["baseline"]["wall_s"]["median"], s["after"]["wall_s"]["median"]
    ax.axhline(mb, color="#829AB1", ls="--", lw=1)
    ax.axhline(ma, color="#087F8C", ls="--", lw=1)
    ax.text(5.65, mb, f"trung vị {mb:.1f} s", va="center", fontsize=8, color="#52677B")
    ax.text(5.65, ma, f"trung vị {ma:.1f} s", va="center", fontsize=8, color="#087F8C")
    ax.set_xticks(list(x), [f"lần {i}" for i in x])
    ax.set_ylabel("giây (clean.py)")
    ax.set_xlim(0.4, 6.6)
    ax.set_ylim(0, max(base) * 1.15)
    ax.spines[["top", "right"]].set_visible(False)
    ax.legend(frameon=False, fontsize=8, loc="upper left")
    fig.savefig(path, bbox_inches="tight", facecolor="white")
    plt.close(fig)


# ---------- docx ----------
def shade(cell, color):
    tc = cell._tc.get_or_add_tcPr()
    sh = OxmlElement("w:shd")
    sh.set(qn("w:val"), "clear")
    sh.set(qn("w:color"), "auto")
    sh.set(qn("w:fill"), color)
    tc.append(sh)


def borders(table, color=LINE):
    tbl = table._tbl.tblPr
    b = OxmlElement("w:tblBorders")
    for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
        e = OxmlElement(f"w:{edge}")
        e.set(qn("w:val"), "single")
        e.set(qn("w:sz"), "4")
        e.set(qn("w:color"), color)
        b.append(e)
    tbl.append(b)


def runs(par, text, size=None, color=None):
    """**đậm** và `code` trong một dòng"""
    for part in re.split(r"(\*\*[^*]+\*\*|`[^`]+`)", text):
        if not part:
            continue
        if part.startswith("**"):
            r = par.add_run(part[2:-2])
            r.bold = True
        elif part.startswith("`"):
            r = par.add_run(part[1:-1])
            r.font.name = MONO
            r.font.size = Pt((size or 11) - 1.5)
            r.font.color.rgb = RGBColor.from_string("243B53")
            continue
        else:
            r = par.add_run(part)
        if size:
            r.font.size = Pt(size)
        if color:
            r.font.color.rgb = RGBColor.from_string(color)


def page_number(section):
    p = section.footer.paragraphs[0]
    p.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    r = p.add_run()
    for tag, text in (("begin", None), (None, "PAGE"), ("end", None)):
        if tag:
            f = OxmlElement("w:fldChar")
            f.set(qn("w:fldCharType"), tag)
            r._r.append(f)
        else:
            t = OxmlElement("w:instrText")
            t.set(qn("xml:space"), "preserve")
            t.text = text
            r._r.append(t)
    r.font.size = Pt(9)
    r.font.color.rgb = RGBColor.from_string(MUTED)


def setup(doc):
    sec = doc.sections[0]
    sec.page_height, sec.page_width = Cm(29.7), Cm(21)
    sec.top_margin = sec.bottom_margin = Cm(2)
    sec.left_margin = sec.right_margin = Cm(2.2)
    st = doc.styles["Normal"]
    st.font.name = FONT
    st.element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
    st.font.size = Pt(11)
    st.font.color.rgb = RGBColor.from_string(INK)
    st.paragraph_format.space_after = Pt(6)
    st.paragraph_format.line_spacing = 1.2
    for name, size, before in (("Title", 18, 0), ("Heading 1", 14, 14), ("Heading 2", 12, 10)):
        h = doc.styles[name]
        h.font.name = FONT
        h.element.rPr.rFonts.set(qn("w:eastAsia"), FONT)
        h.element.rPr.rFonts.set(qn("w:ascii"), FONT)
        h.element.rPr.rFonts.set(qn("w:hAnsi"), FONT)
        h.font.size = Pt(size)
        h.font.bold = True
        h.font.color.rgb = RGBColor.from_string(INK if name == "Title" else TEAL)
        h.paragraph_format.space_before = Pt(before)
        h.paragraph_format.space_after = Pt(6)
        h.paragraph_format.keep_with_next = True
    page_number(sec)


def add_table(doc, rows):
    head, body = rows[0], rows[1:]
    t = doc.add_table(rows=len(rows), cols=len(head))
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    t.autofit = False
    borders(t)
    # cột dài chữ thì rộng hơn, tổng bằng bề rộng trang
    weight = [min(max(len(r[j]) for r in rows), 70) + 8 for j in range(len(head))]
    widths = [Cm(16.6 * w / sum(weight)) for w in weight]
    for j, w in enumerate(widths):
        t.columns[j].width = w
    for i, row in enumerate(rows):
        for j, text in enumerate(row):
            cell = t.cell(i, j)
            cell.width = widths[j]
            p = cell.paragraphs[0]
            p.paragraph_format.space_after = Pt(0)
            p.paragraph_format.line_spacing = 1.1
            runs(p, text, size=9)
            if i == 0:
                shade(cell, "EEF4F6")
                for r in p.runs:
                    r.bold = True
    doc.add_paragraph().paragraph_format.space_after = Pt(2)


def add_code(doc, lines):
    for i, line in enumerate(lines):
        p = doc.add_paragraph()
        p.paragraph_format.space_after = Pt(0)
        p.paragraph_format.line_spacing = 1.0
        pPr = p._p.get_or_add_pPr()
        sh = OxmlElement("w:shd")
        sh.set(qn("w:val"), "clear")
        sh.set(qn("w:color"), "auto")
        sh.set(qn("w:fill"), "F0F4F8")
        pPr.append(sh)
        r = p.add_run(line or " ")
        r.font.name = MONO
        r.font.size = Pt(8)
    doc.add_paragraph().paragraph_format.space_after = Pt(2)


def add_figure(doc, caption, path):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.keep_with_next = True
    p.add_run().add_picture(str(path), width=Cm(16.4))
    c = doc.add_paragraph()
    c.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = c.add_run(caption)
    r.italic = True
    r.font.size = Pt(9)
    r.font.color.rgb = RGBColor.from_string(MUTED)


def build(md, out):
    doc = Document()
    setup(doc)
    lines = md.splitlines()
    i, para = 0, []

    def flush():
        if para:
            runs(doc.add_paragraph(), " ".join(para))
            para.clear()

    while i < len(lines):
        line = lines[i]
        if line.startswith("```"):
            flush()
            j = i + 1
            while not lines[j].startswith("```"):
                j += 1
            add_code(doc, lines[i + 1:j])
            i = j + 1
            continue
        if line.startswith("|"):
            flush()
            block = []
            while i < len(lines) and lines[i].startswith("|"):
                cells = [c.strip() for c in lines[i].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-+:?", c) for c in cells):
                    block.append(cells)
                i += 1
            add_table(doc, block)
            continue
        m = re.match(r"!\[(.*)\]\((.+)\)$", line)
        if m:
            flush()
            add_figure(doc, m.group(1), REPORTS / m.group(2))
        elif line.startswith("# "):
            flush()
            doc.add_paragraph(line[2:], style="Title")
        elif line.startswith("## "):
            flush()
            doc.add_heading(line[3:], level=1)
        elif line.startswith("### "):
            flush()
            doc.add_heading(line[4:], level=2)
        elif re.match(r"- |\d+\. ", line):
            flush()
            style = "List Bullet" if line.startswith("- ") else "List Number"
            text = re.sub(r"^(- |\d+\. )", "", line)
            while i + 1 < len(lines) and lines[i + 1].startswith("  ") and lines[i + 1].strip():
                i += 1
                text += " " + lines[i].strip()
            p = doc.add_paragraph(style=style)
            p.paragraph_format.space_after = Pt(3)
            runs(p, text)
        elif not line.strip():
            flush()
        else:
            para.append(line.strip())
        i += 1
    flush()
    doc.core_properties.title = lines[0].lstrip("# ")
    doc.core_properties.author = "Nhóm đồ án Big Data"
    doc.save(out)


def main():
    FIG.mkdir(exist_ok=True)
    architecture_figure(FIG / "final_architecture.png")
    e01_figure(FIG / "final_e01_runs.png")
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else OUT
    build(SRC.read_text(encoding="utf-8"), out)
    print("saved", out)


if __name__ == "__main__":
    main()
