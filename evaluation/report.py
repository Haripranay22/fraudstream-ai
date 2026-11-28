"""Shared report helpers for rules_eval.py and compare.py (2.08, 2.10)."""

from __future__ import annotations

import numpy as np
import pandas as pd

from evaluation.load import day_index
from evaluation.metrics import Split, in_split, prepare


def split_view(prepared: pd.DataFrame, malerts: pd.DataFrame, split: Split) -> tuple[pd.DataFrame, int, int]:
    df = in_split(prepared, split)
    n_alerts = int(((malerts["day"] >= split.first_day) & (malerts["day"] <= split.last_day)).sum()) if len(malerts) else 0
    return df, n_alerts, split.last_day - split.first_day + 1


def evaluate(ef: pd.DataFrame, malerts: pd.DataFrame, start: pd.Timestamp) -> tuple[pd.DataFrame, pd.DataFrame]:
    malerts = malerts.copy()
    malerts["day"] = day_index(malerts["event_time"], start) if len(malerts) else []
    return prepare(ef, malerts), malerts


def fmt(x) -> str:
    if isinstance(x, (bool, np.bool_)):
        return "yes" if x else "**no**"
    if isinstance(x, (float, np.floating)):
        if np.isnan(x):
            return "-"
        if float(x).is_integer() and abs(x) >= 1:
            return f"{int(x):,}"
        return f"{x:,.0f}" if abs(x) >= 1000 else f"{x:.3f}"
    return f"{x:,}" if isinstance(x, (int, np.integer)) else str(x)


def md_table(df: pd.DataFrame, index_name: str = "") -> str:
    cols = [index_name or (df.index.name or "")] + [str(c) for c in df.columns]
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for idx, row in df.iterrows():
        lines.append("| " + " | ".join([str(idx)] + [fmt(v) for v in row.values]) + " |")
    return "\n".join(lines)
