"""
historical_kpis.py
Chorus AI Systems — Data Analytics Manager (DAM)

Historical comparison rows for KPI cards ("Last week", "4-wk avg", ...).

Every row is computed from the FactLists actually stored in data/factlists/
(one JSON file per pipeline run). Nothing here is hard-coded: if a period
has not accumulated enough stored weeks, that row is simply not shown.

Units:
  "%"  values are stored as decimals (0.905 = 90.5%); deltas shown in pp
  "h"  hours
  "$"  US dollars

direction:
  "up"      — higher value is better  (rates, match %)
  "down"    — lower value is better   (times, costs, unshipped rate)
  "neutral" — informational, no good/bad polarity (carrier mix)
"""

import json
import os
import statistics
from typing import Optional

# Absolute path, so this works whatever the current working directory is.
FACTLIST_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "factlists"
)

KPI_META: dict[str, dict] = {
    "Order to Ship Time":      {"direction": "down",    "unit": "h"},
    "On-Time Ship Rate":       {"direction": "up",      "unit": "%"},
    "Unshipped Orders Rate":   {"direction": "down",    "unit": "%"},
    "Transit Time":            {"direction": "down",    "unit": "h"},
    "On-Time Delivery Rate":   {"direction": "up",      "unit": "%"},
    "Carrier Mix":             {"direction": "neutral", "unit": "%"},  # FedEx share
    "Shipping Cost per Order": {"direction": "down",    "unit": "$"},
    "Cost by Carrier":         {"direction": "down",    "unit": "$"},  # FedEx avg
    "Label Lag":               {"direction": "down",    "unit": "h"},
    "Shipment Match Rate":     {"direction": "up",      "unit": "%"},
}


def _prior_values(kpi_name: str, week_date: str, factlist_dir: str) -> list[float]:
    """Stored final_values for kpi_name from weeks before week_date, oldest first."""
    if not os.path.isdir(factlist_dir):
        return []
    files = sorted(
        f for f in os.listdir(factlist_dir)
        if f.endswith(".json") and f < f"{week_date}.json"
    )
    values = []
    for name in files:
        try:
            with open(os.path.join(factlist_dir, name), encoding="utf-8") as fh:
                entries = json.load(fh)
        except (OSError, ValueError):
            continue
        for e in entries:
            if e.get("kpi_name") == kpi_name and e.get("final_value") is not None:
                values.append(float(e["final_value"]))
                break
    return values


def _fmt_value(v: float, unit: str) -> str:
    if unit == "%":
        return f"{v * 100:.1f}%"
    if unit == "$":
        return f"${v:.2f}"
    return f"{v:.1f}{unit}"


def _fmt_delta(delta: float, unit: str) -> str:
    arrow = "▲" if delta > 0 else "▼"
    if unit == "%":
        return f"{arrow} {abs(delta * 100):.1f}pp"
    if unit == "$":
        return f"{arrow} ${abs(delta):.2f}"
    return f"{arrow} {abs(delta):.1f}{unit}"


def kpi_history(
    kpi_name: str,
    current_value: Optional[float],
    week_date: Optional[str],
    factlist_dir: str = FACTLIST_DIR,
) -> Optional[dict]:
    """
    Comparison rows for one KPI, computed from stored FactLists.

    Returns None if the KPI is unknown or there is no stored history.
    Otherwise:
      {"direction": str, "unit": str, "n_weeks": int,
       "rows": [{"label", "value", "delta", "value_str", "delta_str", "tone"}]}
    where tone is "good", "bad" or "neutral" (the delta is "current minus period").
    """
    meta = KPI_META.get(kpi_name)
    if meta is None or current_value is None or not week_date:
        return None
    values = _prior_values(kpi_name, week_date, factlist_dir)
    if not values:
        return None

    unit, direction = meta["unit"], meta["direction"]
    n = len(values)

    periods = [("Last week", values[-1])]
    if n >= 4:
        periods.append(("4-wk avg", statistics.mean(values[-4:])))
    if n >= 13:
        periods.append(("13-wk avg", statistics.mean(values[-13:])))
    elif n > 4:
        periods.append((f"{n}-wk avg", statistics.mean(values)))
    if n >= 52:
        periods.append(("52-wk avg", statistics.mean(values[-52:])))

    rows = []
    for label, val in periods:
        delta = float(current_value) - val
        # "flat" = the delta would display as zero at this unit's precision
        if unit == "%":
            flat = abs(delta * 100) < 0.05
        elif unit == "$":
            flat = abs(delta) < 0.005
        else:
            flat = abs(delta) < 0.05
        if flat or direction == "neutral":
            tone = "neutral"
        elif (delta > 0) == (direction == "up"):
            tone = "good"
        else:
            tone = "bad"
        rows.append({
            "label":     label,
            "value":     val,
            "delta":     delta,
            "value_str": _fmt_value(val, unit),
            "delta_str": "—" if flat else _fmt_delta(delta, unit),
            "tone":      tone,
        })

    return {"direction": direction, "unit": unit, "n_weeks": n, "rows": rows}
