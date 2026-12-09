"""Tạo reports/checkpoint5_giai_thich.pdf từ file markdown cùng tên (cần google-chrome hoặc chromium)

    python bench/build_explainer_pdf.py
"""
import re
import shutil
import subprocess
from pathlib import Path

import markdown

REPORTS = Path(__file__).resolve().parent.parent / "reports"
SRC = REPORTS / "checkpoint5_giai_thich.md"
CSS = """
@page { size: A4; margin: 15mm 14mm 16mm 14mm; }
body { font-family: Arial, 'Liberation Sans', sans-serif; font-size: 10pt; line-height: 1.5; color: #102A43; }
h1 { font-size: 19pt; margin: 0 0 2pt; }
.byline { color: #52677B; font-size: 9pt; margin: 0 0 10pt; }
h2 { font-size: 13.5pt; color: #087F8C; margin: 16pt 0 6pt; padding-bottom: 3pt; border-bottom: 1px solid #D9E2EC; break-after: avoid; }
p { margin: 4pt 0 6pt; }
table { border-collapse: collapse; width: 100%; margin: 6pt 0 10pt; font-size: 8.8pt; }
th, td { border: 1px solid #D9E2EC; padding: 3.5pt 5pt; vertical-align: top; text-align: left; }
th { background: #EEF4F6; }
tr { break-inside: avoid; }
code { font-family: 'Courier New', monospace; font-size: 8.6pt; background: #F0F4F8; padding: 0 2px; border-radius: 3px; }
pre { background: #102A43; color: #E3EBF1; padding: 8pt 10pt; border-radius: 6px; font-size: 8.4pt; line-height: 1.4;
      break-inside: avoid; white-space: pre-wrap; }
pre code { background: none; color: inherit; padding: 0; }
img.fig { width: 100%; margin: 4pt 0 8pt; }
ul, ol { margin: 3pt 0 7pt; padding-left: 16pt; } li { margin: 2pt 0; }
.arch { display: flex; align-items: stretch; gap: 4pt; margin: 8pt 0 10pt; break-inside: avoid; }
.arch .layer { flex: 1; border: 1.5px solid #087F8C; border-radius: 7px; padding: 6pt; background: #F6F9FA; font-size: 8.4pt; line-height: 1.35; }
.arch .layer.b { border-color: #A76B45; }
.arch .layer b { display: block; font-size: 10pt; color: #087F8C; margin-bottom: 2pt; }
.arch .layer.b b { color: #A76B45; }
.arch .layer span { display: block; }
.arch .arrow { align-self: center; color: #52677B; font-size: 14pt; }
"""


def main():
    src = SRC.read_text(encoding="utf-8")
    # câu hỏi in đậm ở mục phản biện: xuống dòng trước câu trả lời
    src = re.sub(r"^(\*\*[^\n]*\?\*\*)$", r"\1  ", src, flags=re.M)
    body = markdown.markdown(src, extensions=["tables", "fenced_code", "md_in_html"])
    html = REPORTS / "_checkpoint5_giai_thich.html"
    html.write_text(f"<!doctype html><html lang='vi'><head><meta charset='utf-8'><title>Đồ án 5 – giải thích chi tiết</title>"
                    f"<style>{CSS}</style></head><body>{body}</body></html>", encoding="utf-8")
    chrome = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chromium-browser")
    pdf = REPORTS / "checkpoint5_giai_thich.pdf"
    subprocess.run([chrome, "--headless=new", "--no-sandbox", "--disable-gpu", "--no-pdf-header-footer",
                    f"--print-to-pdf={pdf}", html.as_uri()], check=True, capture_output=True)
    html.unlink()
    print("saved", pdf)


if __name__ == "__main__":
    main()
