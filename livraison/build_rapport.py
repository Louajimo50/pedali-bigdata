# -*- coding: utf-8 -*-
"""Rapport final : rapport/rapport.md -> PDF (page de garde, sommaire paginé, liste des figures, signets).

    python livraison/build_rapport.py [dossier_sortie]

Deux passes avec Edge headless : la première sert à lire, dans les liens internes du sommaire,
la page réelle de chaque titre ; la seconde écrit ces numéros dans le sommaire.
"""
import html
import re
import subprocess
import sys
from pathlib import Path

import pymupdf
from markdown_it import MarkdownIt

PROJ = Path(__file__).resolve().parents[1]
OUT = Path(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1] != "-" else PROJ / "livraison"
MD = PROJ / "rapport" / (sys.argv[2] if len(sys.argv) > 2 else "rapport.md")
PDF_NAME = sys.argv[3] if len(sys.argv) > 3 else "Rapport_Pedali_Final.pdf"
ASSETS = PROJ / "rapport" / "assets"
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"

text = MD.read_text(encoding="utf-8")
m = re.match(r"^---\n(.*?)\n---\n", text, re.S)
meta = dict(re.findall(r'^(\w+):\s*"(.*)"$', m.group(1), re.M))
body_md = text[m.end():]

md = MarkdownIt("commonmark", {"html": True, "typographer": False}).enable("table")
body = md.render(body_md)

# --- titres : identifiants + entrées du sommaire -------------------------------------------
toc = []  # (niveau, id, texte)
def head(mo):
    lvl, inner = int(mo.group(1)), mo.group(2)
    hid = f"h{len(toc) + 1}"
    toc.append((lvl, hid, re.sub(r"<[^>]+>", "", html.unescape(inner))))
    cls = ' class="chap"' if lvl == 1 else ""
    return f'<h{lvl} id="{hid}"{cls}>{inner}</h{lvl}>'
body = re.sub(r"<h([12])>(.*?)</h\1>", head, body)

# --- figures --------------------------------------------------------------------------------
figs = []  # (id, legende)
WIDTH = {"00_architecture": "74%", "01_spark": "62%", "02_dag": "29%", "network": "42%", "05b_streaming": "52%", "09c_dashboard": "78%"}
def fig(mo):
    src, alt = mo.group(1), html.unescape(mo.group(2))
    path = (MD.parent / src).resolve()
    w = next((v for k, v in WIDTH.items() if k in src), "80%")
    fid = f"f{len(figs) + 1}"
    figs.append((fid, alt))
    return (f'<figure id="{fid}"><img src="{path.as_uri()}" style="width:{w}" alt="{html.escape(alt)}">'
            f'<figcaption>{html.escape(alt)}</figcaption></figure>')
body = re.sub(r'<p><img src="([^"]+)" alt="([^"]*)"\s*/?></p>', fig, body)


def esc(s):
    return html.escape(s)


def toc_html(pages):
    rows = []
    for lvl, hid, t in toc:
        pg = pages.get(hid, "")
        rows.append(f'<div class="t{lvl}"><a href="#{hid}"><span class="tt">{esc(t)}</span>'
                    f'<span class="dots"></span><span class="pn">{pg}</span></a></div>')
    frows = []
    for fid, cap in figs:
        pg = pages.get(fid, "")
        frows.append(f'<div class="t2"><a href="#{fid}"><span class="tt">{esc(cap.split(" : ")[0])}</span>'
                     f'<span class="dots"></span><span class="pn">{pg}</span></a></div>')
    return ('<section class="toc"><h1 class="nonum">Sommaire</h1>' + "".join(rows) +
            '<h2 class="lof">Liste des figures</h2>' + "".join(frows) + "</section>")


COVER = f"""
<section class="cover">
  <div class="logos">
    <img src="{(ASSETS / 'logo_emsi.png').as_uri()}" class="lemsi" alt="EMSI">
    <img src="{(ASSETS / 'logo_honoris.png').as_uri()}" class="lhon" alt="Honoris United Universities">
  </div>
  <div class="mid">
    <p class="kind">{esc(meta.get("kind", "Rapport de projet"))}</p>
    <p class="mod">{esc(meta['module'])}</p>
    <div class="bar"></div>
    <h1 class="ctitle">{esc(meta['title'])}</h1>
    <p class="csub">{esc(meta['subtitle'])}</p>
    <div class="bar"></div>
    <table class="who">
      <tr><td class="k">Réalisé par</td><td>{esc(meta['author']).replace(' — ', '<br>')}</td></tr>
      <tr><td class="k">Encadré par</td><td>{esc(meta['supervisor'])}</td></tr>
    </table>
  </div>
  <p class="year">{esc(meta['year'])}</p>
</section>
"""

CSS = """
@page { size: A4; margin: 12mm 13mm 12.5mm 13mm;
  @bottom-left { content: "Pedali.ma — KIND_FOOT"; font: 8pt 'Segoe UI', sans-serif; color: #7a8190; }
  @bottom-right { content: counter(page); font: 8.5pt 'Segoe UI', sans-serif; color: #1f3a5f; }
  @top-right { content: "EMSI — Écosystème Big Data 2"; font: 8pt 'Segoe UI', sans-serif; color: #7a8190; } }
@page :first { margin: 0; @bottom-left { content: none } @bottom-right { content: none } @top-right { content: none } }
body { font-family: 'Segoe UI', Calibri, Arial, sans-serif; font-size: 9.3pt; line-height: 1.33; color: #1d2230; margin: 0; }

/* page de garde */
.cover { height: 297mm; width: 210mm; box-sizing: border-box; padding: 20mm 22mm 18mm; display: flex; flex-direction: column;
  page-break-after: always; border-top: 9mm solid #1f3a5f; }
.logos { display: flex; justify-content: space-between; align-items: center; }
.lemsi { height: 19mm; } .lhon { height: 17mm; }
.mid { flex: 1; display: flex; flex-direction: column; justify-content: center; }
.kind { font-size: 13pt; letter-spacing: 3px; text-transform: uppercase; color: #b4501a; font-weight: 600; margin: 0 0 4px; }
.mod { font-size: 12pt; color: #3d4658; margin: 0 0 12px; }
.bar { height: 2.5px; background: #1f3a5f; width: 100%; margin: 6px 0 14px; }
.ctitle { font-size: 26pt; line-height: 1.18; color: #1f3a5f; margin: 6px 0 10px; border: none; padding: 0; }
.csub { font-size: 13.5pt; line-height: 1.4; color: #3d4658; margin: 0 0 8px; }
.who { width: auto; border-collapse: collapse; margin-top: 18px; font-size: 12pt; }
.who td { border: none; padding: 5px 18px 5px 0; vertical-align: top; background: none !important; }
.who td.k { color: #7a8190; font-weight: 600; width: 40mm; }
.year { text-align: center; font-size: 11.5pt; color: #3d4658; margin: 0; }

/* sommaire */
.toc { page-break-after: always; }
.toc h1 { margin-top: 0; }
.toc .t1, .toc .t2 { margin: 0; }
.toc a { display: flex; align-items: baseline; color: inherit; text-decoration: none; }
.toc .t1 a { font-weight: 600; color: #1f3a5f; margin-top: 5px; font-size: 10pt; }
.toc .t2 a { padding-left: 7mm; font-size: 9pt; margin-top: 0; line-height: 1.3; }
.toc .dots { flex: 1; border-bottom: 1.2px dotted #9aa3b2; margin: 0 6px 3px; }
.toc .pn { min-width: 8mm; text-align: right; }
.toc h2.lof { margin-top: 12px; }

/* corps */
h1 { font-size: 13.5pt; color: #1f3a5f; border-bottom: 2px solid #1f3a5f; padding-bottom: 2px; margin: 10px 0 5px; page-break-after: avoid; }
h1.chap { page-break-before: auto; }
h2 { font-size: 10.6pt; color: #1f3a5f; margin: 6px 0 2px; page-break-after: avoid; }
p { margin: 2px 0 4px; text-align: justify; hyphens: auto; }
ul, ol { margin: 3px 0 7px 16px; padding-left: 4px; } li { margin: 2px 0; text-align: justify; }
code { font-family: Consolas, 'Courier New', monospace; font-size: 8.8pt; background: #eef1f6; padding: 0 2px; border-radius: 2px; }
pre { font-family: Consolas, monospace; font-size: 7.9pt; line-height: 1.3; background: #f5f7fa; border: 1px solid #d9dfe7;
      border-left: 3px solid #1f3a5f; padding: 5px 8px; white-space: pre-wrap; page-break-inside: avoid; margin: 5px 0 7px; }
pre code { background: none; padding: 0; font-size: inherit; }
table { border-collapse: collapse; width: 100%; margin: 2px 0 6px; font-size: 8.5pt; page-break-inside: avoid; }
th, td { border: 1px solid #cdd4de; padding: 1.5px 5px; vertical-align: top; }
th { background: #1f3a5f; color: #fff; text-align: left; font-weight: 600; }
tr:nth-child(even) td { background: #f5f7fa; }
p.tcap { font-size: 9pt; font-weight: 600; color: #1f3a5f; margin: 8px 0 2px; text-align: left; page-break-after: avoid; }
figure { margin: 4px auto 5px; text-align: center; page-break-inside: avoid; }
figure img { border: 1px solid #cdd4de; max-width: 100%; }
figcaption { font-size: 8.8pt; color: #3d4658; font-style: italic; margin-top: 3px; }
strong { color: #10172a; }
"""


def render(pages):
    doc = f"""<!DOCTYPE html><html lang="fr"><head><meta charset="utf-8"><title>{esc(meta['title'])}</title>
<style>{CSS.replace("KIND_FOOT", meta.get("kind", "Rapport de projet")).replace("font-size: 9.3pt; line-height: 1.33", ("font-size: " + meta["body_pt"] + "pt; line-height: 1.36") if "body_pt" in meta else "font-size: 9.3pt; line-height: 1.33")}</style></head><body>{COVER}{toc_html(pages)}{body}</body></html>"""
    OUT.mkdir(parents=True, exist_ok=True)
    h = OUT / "_rapport.html"
    h.write_text(doc, encoding="utf-8")
    pdf = OUT / PDF_NAME
    subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--no-pdf-header-footer", "--allow-file-access-from-files",
                    f"--print-to-pdf={pdf}", h.as_uri()], check=True, timeout=180)
    h.unlink()
    return pdf


def target_pages(pdf):
    """Lit les liens internes du sommaire (pages 2 et suivantes) : id -> numéro de page."""
    d = pymupdf.open(pdf)
    ids = [hid for _, hid, _ in toc] + [fid for fid, _ in figs]
    links = []
    for pno in range(1, min(4, d.page_count)):
        for ln in d[pno].get_links():
            if ln.get("kind") in (pymupdf.LINK_GOTO, pymupdf.LINK_NAMED) and ln.get("page", -1) >= 0:
                links.append(ln["page"] + 1)
    d.close()
    return dict(zip(ids, links)) if len(links) >= len(ids) else {}


pdf = render({})
pages = target_pages(pdf)
if not pages:
    sys.exit("liens internes du sommaire introuvables")
pdf = render(pages)
pages2 = target_pages(pdf)
if pages2 != pages:  # le sommaire a pu changer de longueur : une passe de plus
    pages = pages2
    pdf = render(pages)

# signets (plan du PDF)
d = pymupdf.open(pdf)
outline = [[1, "Page de garde", 1], [1, "Sommaire", 2]]
outline += [[lvl, t, pages[hid]] for lvl, hid, t in toc]
d.set_toc(outline)
d.set_metadata({"title": meta["title"], "author": meta["author"].replace(" — ", ", "),
                "subject": "Rapport de projet — " + meta["module"]})
tmp = pdf.with_suffix(".tmp.pdf")
d.save(tmp, garbage=3, deflate=True); d.close(); tmp.replace(pdf)
n = pymupdf.open(pdf).page_count
body_pages = n - pages[toc[0][1]] + 1
print(pdf, f"pages = {n} (corps du rapport : {body_pages} pages, hors page de garde et sommaire)")
