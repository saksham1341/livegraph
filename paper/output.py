"""Save a finished paper to disk: Markdown always; a styled HTML and a PDF best-effort
(PDF needs weasyprint + its system libs, so it degrades gracefully to HTML)."""
from __future__ import annotations
import os
import html as _html

_CSS = """<style>
body{max-width:720px;margin:44px auto;padding:0 28px;font:16px/1.65 Georgia,'Times New Roman',serif;color:#111}
h1{font-size:26px;line-height:1.25;text-align:center;margin:0 0 4px}
h2{font-size:19px;border-bottom:1px solid #ddd;padding-bottom:5px;margin:28px 0 10px}
h3{font-size:16px;margin:18px 0 6px} p{margin:10px 0;text-align:justify}
ul,ol{padding-left:24px} a{color:#1a5fb4;word-break:break-all}
code{background:#f3f3f3;padding:1px 5px;border-radius:3px;font:.88em ui-monospace,monospace}
blockquote{border-left:3px solid #ccc;margin:10px 0;padding:2px 16px;color:#555}
@media print{body{margin:0;max-width:none}}
</style>"""


def save_paper(title: str, paper_md: str, out_dir: str | None = None) -> dict:
    out_dir = out_dir or os.environ.get("PAPER_OUT_DIR", ".")
    os.makedirs(out_dir, exist_ok=True)
    md_path = os.path.join(out_dir, "survey_paper.md")
    with open(md_path, "w") as f:
        f.write(paper_md.rstrip() + "\n")
    out = {"markdown": os.path.abspath(md_path)}
    try:
        import markdown
        safe = paper_md.replace("<", "&lt;").replace(">", "&gt;")   # neutralize raw HTML
        body = markdown.markdown(safe, extensions=["extra", "sane_lists"])
        page = ("<!doctype html><meta charset='utf-8'><title>"
                + _html.escape(title[:90]) + "</title>" + _CSS + "<body>" + body + "</body>")
        html_path = os.path.join(out_dir, "survey_paper.html")
        with open(html_path, "w") as f:
            f.write(page)
        out["html"] = os.path.abspath(html_path)
        try:
            from weasyprint import HTML
            pdf_path = os.path.join(out_dir, "survey_paper.pdf")
            HTML(string=page).write_pdf(pdf_path)
            out["pdf"] = os.path.abspath(pdf_path)
        except Exception as e:
            out["pdf"] = f"(PDF unavailable: {type(e).__name__} — HTML saved instead)"
    except Exception as e:
        out["html"] = f"(HTML unavailable: {type(e).__name__})"
    return out
