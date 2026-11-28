"""2.08 rules evaluation: v1 as the stream ran it, plus an offline threshold sweep (#88-#90).

Run (after score_stream.py): make spark JOB=evaluation/rules_eval.py
Writes reports/rules_v1.md and reports/rules_sweep.csv. It only reports: changing thresholds is the owner's call.

Honesty rules (#88): v1's thresholds were set looking at all days, so only TEST days (29-42) count as held out.
The sweep picks its best setting on TUNE days (4-28) and is then shown on TEST days once.
"""

from __future__ import annotations

import argparse
import itertools
from dataclasses import replace

import numpy as np
import pandas as pd

from evaluation.load import day_index, eval_frame, load_all, spark_session
from evaluation.metrics import TEST, TUNE, Split, in_split, per_action, per_pattern, per_reason, prepare, summary
from evaluation.replay import replay, with_baselines
from streaming.rules_core import DEFAULT, RULES_VERSION

SWEEP = {"probe_max_amount": (3.0, 5.0, 10.0), "spike_ratio": (4.0, 5.0, 6.0), "velocity_count": (4, 5, 6)}   # #81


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


def section(title: str, df: pd.DataFrame, malerts: pd.DataFrame) -> list[str]:
    out = [f"### {title}"]
    for split in (TUNE, TEST):
        d, n_alerts, days = split_view(df, malerts, split)
        s = pd.DataFrame([summary(d, n_alerts, days)], index=[split.name])
        out += [f"**{split.name} (days {split.first_day}-{split.last_day})**", "",
                md_table(s.T.rename(columns={split.name: "value"}), "metric"), "",
                md_table(per_pattern(d), "pattern"), "", md_table(per_reason(d), "reason"), "",
                md_table(per_action(d), "action"), ""]
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ingest", default="data/ingest")
    ap.add_argument("--profiles", default="data/profiles")
    ap.add_argument("--out", default="reports")
    args = ap.parse_args()

    spark = spark_session("rules-eval")
    t = load_all(spark)
    start = t["raw"]["event_time"].min()

    # v1 as the stream ran it (official numbers)
    stream_alerts = t["alerts"][t["alerts"]["alert_type"] == "merchant"][["merchant_id", "event_time", "card_ids"]]
    ef = eval_frame(t["raw"], t["scored"], t["labels"])
    v1, v1_alerts = evaluate(ef, stream_alerts, start)

    # offline replay inputs: the clean txns + nightly snapshots
    clean = spark.read.parquet(args.ingest).toPandas()
    clean["event_time"] = pd.to_datetime(clean["event_time"])
    clean["amount"] = clean["amount"].astype(float)
    base = with_baselines(clean, spark.read.parquet(f"{args.profiles}/customer_category").toPandas(),
                          spark.read.parquet(f"{args.profiles}/category").toPandas())

    replay_v1, _ = replay(base, DEFAULT)
    both = t["scored"][["txn_id", "action"]].merge(replay_v1, on="txn_id", suffixes=("_stream", "_replay"))
    agreement = float((both["action_stream"] == both["action_replay"]).mean())
    print(f"v1 replay vs stream: same action on {agreement:.4%} of {len(both):,} txns")

    rows = []
    for values in itertools.product(*SWEEP.values()):
        cfg = replace(DEFAULT, **dict(zip(SWEEP, values)))
        dec, mal = replay(base, cfg)
        prepared, mal = evaluate(eval_frame(t["raw"], dec, t["labels"]), mal, start)
        for split in (TUNE, TEST):
            d, n_alerts, days = split_view(prepared, mal, split)
            rows.append({**dict(zip(SWEEP, values)), "split": split.name, **summary(d, n_alerts, days)})
        print("swept", dict(zip(SWEEP, values)))
    sweep = pd.DataFrame(rows)
    sweep.to_csv(f"{args.out}/rules_sweep.csv", index=False)

    tune = sweep[sweep["split"] == "tune"]
    ok = tune[tune["meets_spec"]]
    best = (ok if len(ok) else tune).sort_values("cost_total").iloc[0]
    key = list(SWEEP)
    best_test = sweep[(sweep["split"] == "test") & (sweep[key] == best[key]).all(axis=1)].iloc[0]
    v1_test = summary(*split_view(v1, v1_alerts, TEST))

    show = ["intervention_rate", "txn_recall", "dollar_recall", "decline_precision", "step_up_fp_per_tp",
            "review_cases_per_day", "cost_total", "cost_saved_share", "meets_spec"]
    compare = pd.DataFrame({"v1 (stream)": {k: v1_test[k] for k in show}, "best on tune (replay)": best_test[show]})
    sweep_view = tune.set_index(key)[show].sort_values("cost_total")

    report = [f"# Rules evaluation ({RULES_VERSION}, 2.08)", "",
              "Synthetic data, seed 42, 42 simulated days, 1.5% fraud (oversampled, #28). Labels are instant (#39).",
              "Thresholds of v1 were set looking at all days: **only TEST days (29-42) are held out.**",
              f"Denominator = every labeled fraud txn, scored or not (#72). Costs and limits: decision #62.", "",
              f"Offline replay vs the stream: same action on **{agreement:.3%}** of txns (the rest: micro-batch grouping, 2.07).", "",
              "## Held-out comparison (TEST days)", "",
              f"Best sweep setting on TUNE days (lowest cost that meets #62): "
              f"{', '.join(f'{k}={best[k]}' for k in key)}", "", md_table(compare, "metric"), "",
              "## Sweep (TUNE days, sorted by cost)", "", md_table(sweep_view, " / ".join(key)), "",
              "## v1 in detail (stream output)", ""] + section("v1", v1, v1_alerts)
    with open(f"{args.out}/rules_v1.md", "w") as f:
        f.write("\n".join(report) + "\n")
    print(f"wrote {args.out}/rules_v1.md and {args.out}/rules_sweep.csv")
    print(md_table(compare, "metric"))
    spark.stop()


if __name__ == "__main__":
    main()
