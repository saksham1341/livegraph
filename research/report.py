"""Report artifact for the research pipeline. The synthesize tool calls this to write
the final report to disk. This is a DEVELOPER concern -- the framework knows nothing
about reports; it only runs the graph."""
from __future__ import annotations
import os


def save_report(goal: str, answer_md: str, out_dir: str | None = None) -> dict:
    """Write the research report to disk as a markdown file. Returns its absolute path.
    Output dir comes from RESEARCH_REPORT_DIR (default: current directory)."""
    out_dir = out_dir or os.environ.get("RESEARCH_REPORT_DIR", ".")
    os.makedirs(out_dir, exist_ok=True)
    doc = answer_md if answer_md.lstrip().startswith("#") else f"# {goal}\n\n{answer_md}"
    path = os.path.join(out_dir, "research_report.md")
    with open(path, "w") as f:
        f.write(doc.rstrip() + "\n")
    return {"report": os.path.abspath(path)}
