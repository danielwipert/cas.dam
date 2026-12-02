"""
patch_dashboard_snapshot.py
Refreshes the history rows and KPI definitions in the published dashboard
snapshot (docs/dashboard/index.html) without re-rendering the whole page.

Why: the snapshot's source run data is not in the repo, so a full re-render
would lose its verified insight text. This script only replaces the parts
computed from stored FactLists, after checking that every headline KPI value
on the page matches the stored FactList for the given week.

Run from app/:  python scripts/patch_dashboard_snapshot.py 2026-04-04
"""
import html
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.schemas import FactListEntry
from core.report_renderer import KPI_DEFINITIONS, _fmt_val_parts, _hist_rows_html

APP_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAPSHOT = os.path.join(APP_DIR, "..", "docs", "dashboard", "index.html")


def main(week_date: str) -> None:
    with open(os.path.join(APP_DIR, "data", "factlists", f"{week_date}.json")) as fh:
        facts = [FactListEntry(**e) for e in json.load(fh)]
    with open(SNAPSHOT, encoding="utf-8") as fh:
        page = fh.read()

    for f in facts:
        name = re.escape(f.kpi_name)
        # 1. Safety check: the card's headline number must match stored data.
        card = re.search(
            rf'<div class="kcd-name">{name}</div>(.*?)<div class="hist-block">', page, re.S
        )
        if not card:
            sys.exit(f"Card not found for {f.kpi_name}")
        num, _unit = _fmt_val_parts(f)
        if f">{num}<" not in card.group(1):
            sys.exit(f"Value mismatch for {f.kpi_name}: expected {num} on page")

        # 2. Replace the history rows inside that card.
        # The hist-block sits on one line: <div class="hist-block">ROWS</div>\n
        page, n = re.subn(
            rf'(<div class="kcd-name">{name}</div>.*?<div class="hist-block">)[^\n]*\n',
            lambda m: m.group(1) + _hist_rows_html(f) + "</div>\n",
            page, count=1, flags=re.S,
        )
        if n != 1:
            sys.exit(f"History block not replaced for {f.kpi_name}")

        # 3. Replace the provenance definition.
        page, n = re.subn(
            rf'(<span class="prov-id">{f.fact_id}</span>\s*<span class="prov-name">{name}</span>\s*'
            rf'<span class="prov-formula">).*?(</span>)',
            lambda m: m.group(1) + html.escape(KPI_DEFINITIONS[f.kpi_name]) + m.group(2),
            page, count=1, flags=re.S,
        )
        if n != 1:
            sys.exit(f"Definition not replaced for {f.kpi_name}")

    # 4. Neutral-delta colour (added with the history fix).
    if ".ph-delta.dz" not in page:
        page = page.replace(
            ".ph-delta.dn { color: var(--red);   }",
            ".ph-delta.dn { color: var(--red);   }\n.ph-delta.dz { color: var(--text-2); }",
        )

    with open(SNAPSHOT, "w", encoding="utf-8") as fh:
        fh.write(page)
    print(f"Patched {len(facts)} KPI cards in {os.path.normpath(SNAPSHOT)}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "2026-04-04")
