# -*- coding: utf-8 -*-
"""Construit le rapport final (rapport/rapport.md -> PDF) avec markdown-it et Edge headless.

    python livraison/build_rapport.py [dossier_sortie]
"""
import re
import subprocess
import sys
from pathlib import Path

from markdown_it import MarkdownIt

PROJ = Path(__file__).resolve().parents[1]
OUT = Path(sys.argv[1]) if len(sys.argv) > 1 else PROJ / "livraison"
MD = PROJ / "rapport" / "rapport.md"
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"

text = MD.read_text(encoding="utf-8")
m = re.match(r"^---\n(.*?)\n---\n", text, re.S)
meta = dict(re.findall(r'^(\w+):\s*"(.*)"$', m.group(1), re.M))
body_md = text[m.end():]

md = MarkdownIt("commonmark", {"html": False, "typographer": False}).enable("table")
body = md.render(body_md)

# images : chemins relatifs a rapport/ -> URI absolue ; alt -> legende
def fig(mo):
    src, alt = mo.group(1), mo.group(2)
    path = (MD.parent / src).resolve()
    cls = "fig"
    if "01_spark" in src:
        cls += " w100"
    elif "02_dag" in src:
        cls += " w45"
    elif "network" in src:
        cls += " w62"
    return (f'<figure class="{cls}"><img src="{path.as_uri()}" alt="{alt}">'
            f'<figcaption>{alt}</figcaption></figure>')

body = re.sub(r'<p><img src="([^"]+)" alt="([^"]*)"\s*/?></p>', fig, body)
# chaque partie commence par un h1 ; « Partie N » sans saut de page force pour tenir en 10 pages
CSS = """
@page { size: A4; margin: 14mm 14mm 15mm 14mm;
  @bottom-center { content: "Pedali.ma — Rapport — page " counter(page) " / " counter(pages); font: 8pt 'Segoe UI', sans-serif; color: #667; } }
body { font-family: 'Segoe UI', Calibri, Arial, sans-serif; font-size: 10pt; line-height: 1.38; color: #1b1d22; }
.head { border-bottom: 2.5px solid #1f3a93; padding-bottom: 6px; margin-bottom: 8px; }
.head .t { font-size: 18pt; font-weight: 700; color: #1f3a93; }
.head .s { font-size: 10.5pt; color: #333; margin-top: 2px; }
.head .m { font-size: 9pt; color: #444; margin-top: 4px; }
h1 { font-size: 13pt; color: #1f3a93; border-bottom: 1.2px solid #c9d3ea; padding-bottom: 2px; margin: 12px 0 5px; page-break-after: avoid; }
h2 { font-size: 11pt; color: #1f3a93; margin: 9px 0 4px; page-break-after: avoid; }
p { margin: 3px 0 5px; text-align: justify; }
ul, ol { margin: 2px 0 5px 16px; padding-left: 4px; } li { margin: 1px 0; }
code { font-family: Consolas, 'Courier New', monospace; font-size: 8.3pt; background: #f1f3f7; padding: 0 2px; border-radius: 2px; }
pre { font-family: Consolas, monospace; font-size: 7.6pt; line-height: 1.25; background: #f6f8fa; border: 1px solid #dde3ea;
      border-left: 3px solid #1f3a93; padding: 4px 7px; white-space: pre-wrap; page-break-inside: avoid; margin: 4px 0; }
pre code { background: none; padding: 0; font-size: inherit; }
table { border-collapse: collapse; width: 100%; margin: 4px 0 7px; font-size: 8.9pt; page-break-inside: avoid; }
th, td { border: 1px solid #cfd6df; padding: 2px 5px; vertical-align: top; }
th { background: #e8edf7; text-align: left; }
figure { margin: 5px auto 7px; text-align: center; page-break-inside: avoid; }
figure img { border: 1px solid #cfd6df; max-width: 100%; }
figure.w100 img { width: 100%; } figure.w45 img { width: 45%; } figure.w62 img { width: 62%; }
figcaption { font-size: 8.2pt; color: #445; font-style: italic; margin-top: 2px; }
strong { color: #111; }
"""
html = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>{meta['title']}</title>
<style>{CSS}</style></head><body>
<div class="head"><div class="t">{meta['title']}</div><div class="s">{meta['subtitle']}</div>
<div class="m"><b>{meta['author']}</b> · Rapport final (Parties 1 à 6) · {meta['date']}</div></div>
{body}</body></html>"""

OUT.mkdir(parents=True, exist_ok=True)
html_path = OUT / "_rapport.html"
html_path.write_text(html, encoding="utf-8")
pdf = OUT / "Rapport_Pedali_Final.pdf"
subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", "--allow-file-access-from-files",
                f"--print-to-pdf={pdf}", html_path.as_uri()], check=True, timeout=180)
html_path.unlink()
import pymupdf  # noqa: E402
print(pdf, "pages =", pymupdf.open(pdf).page_count)
