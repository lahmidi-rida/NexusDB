"""Build a portable interactive report with no external scripts."""

from pathlib import Path
import json
from engine import demo

if __name__ == "__main__":
    data = demo()
    template = Path("template.html").read_text(encoding="utf8")
    report = template.replace(
        "REPORT_DATA", json.dumps(data, allow_nan=False).replace("<", r"\u003c")
    )
    Path("report.html").write_text(report, encoding="utf8")
    print(data[0], "→ report.html")
