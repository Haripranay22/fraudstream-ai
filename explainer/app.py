"""5.04 Fraud alert desk (#111, #112): alerts -> why it fired -> optional AI explanation, plus a Performance tab.

Run: make app        (Snowflake, http://localhost:8501)
     make app-demo   (built-in sample data, no Snowflake or OpenAI needed)
"""

from __future__ import annotations

import json
import os

import pandas as pd
import streamlit as st
from dotenv import load_dotenv

from evaluation.metrics import TEST
from explainer.evidence import ACTION_LABEL, MCC_NAMES, REASON_NAMES, evidence, reasons_of

load_dotenv()
DEMO = os.environ.get("FRAUDSTREAM_DEMO") == "1"
# Not computed from the current data: Kafka-in -> start of the scoring batch, measured once on a paced replay (#96).
# A bulk load would measure backlog instead. Re-measure with `make spark JOB=evaluation/latency.py`.
PACED_LATENCY = "p50 5.4 s · p95 8.3 s"
MODEL = "data/models/xgb-v1"
TEST_FROM_DAY = TEST.first_day               # the model's held-out days (#90): compare rules vs model only there
DISPOSITIONS = {"confirmed_fraud": "✅ Confirmed fraud", "false_positive": "❌ False positive", "unsure": "❔ Unsure"}
st.set_page_config(page_title="Fraud alert desk", page_icon="🛡️", layout="wide")
st.markdown("""<style>
  .block-container {padding-top: 1.6rem; max-width: 1500px;}
  div[data-testid="stMetric"] {background: rgba(128,128,128,0.08); border-radius: 10px; padding: 10px 14px;}
  div[data-testid="stMetricValue"] {font-size: 1.6rem;}
  .why {border-left: 4px solid #f0a020; padding: 6px 12px; margin: 6px 0; background: rgba(240,160,32,0.07);
        border-radius: 0 8px 8px 0;}
  .why b {display: block; margin-bottom: 2px;}
  .verified {color: #2e9e5b; font-weight: 600;}
</style>""", unsafe_allow_html=True)


# ---- data ----------------------------------------------------------------------------------------------------

@st.cache_resource
def connection():
    from loader.kafka_to_snowflake import connect
    return connect()


def runner():
    if DEMO:
        from explainer import demo_data
        return demo_data.runner
    from explainer.queries import SnowflakeRunner
    return SnowflakeRunner(connection())


def sql(query: str) -> pd.DataFrame:
    from explainer.queries import plain
    cur = connection().cursor()
    try:
        cur.execute(query)
        cols = [d[0].lower() for d in cur.description]
        return pd.DataFrame([{c: plain(v) for c, v in zip(cols, r)} for r in cur.fetchall()], columns=cols)
    finally:
        cur.close()


@st.cache_data(ttl=60)
def latest_alerts() -> pd.DataFrame:
    if DEMO:
        from explainer.demo_data import ALERTS
        df = pd.DataFrame(ALERTS)
    else:
        from explainer.queries import APP_LATEST_ALERTS
        df = sql(APP_LATEST_ALERTS)
    if not df.empty:
        df["reason_list"] = df["reasons"].map(reasons_of)
    return df


@st.cache_data(ttl=300)
def performance() -> dict[str, pd.DataFrame]:
    if DEMO:
        from explainer.demo_data import COMPARE, PERF
        out = {k: pd.DataFrame(v) for k, v in PERF.items()}
        out["compare"] = pd.DataFrame(COMPARE)
        demo = st.session_state.get("demo_dispositions", {}).values()
        out["dispositions"] = (pd.DataFrame(list(demo)).groupby("disposition").size().rename("alerts").reset_index()
                               if demo else pd.DataFrame(columns=["disposition", "alerts"]))
        return out
    from explainer import queries as q
    return {"totals": sql(q.APP_PERF_TOTALS), "rules": sql(q.APP_PERF_RULES), "patterns": sql(q.APP_PERF_PATTERNS),
            "daily": sql(q.APP_PERF_DAILY), "model": sql(q.APP_PERF_MODEL), "compare": sql(q.APP_PERF_COMPARE),
            "dispositions": sql(q.APP_DISPOSITION_SUMMARY)}


def ts(value) -> str:
    """Timestamps to the second (no microseconds)."""
    return str(value)[:19].replace("T", " ") if value is not None else "—"


def money(a) -> str:
    return "—" if a is None or pd.isna(a) else (f"${a:,.0f}" if abs(a) >= 1000 else f"${a:,.2f}")


def table_view(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "When": pd.to_datetime(df["event_time"]).dt.strftime("%b %d %H:%M"),
        "Action": df["action"].map(ACTION_LABEL).fillna(df["action"]),
        "Why": df["reason_list"].map(lambda rs: ", ".join(REASON_NAMES.get(r, r) for r in rs)),
        "Amount": df["amount"].map(money),
        "Card / merchant": df["entity_id"],
    })


# ---- alert desk ----------------------------------------------------------------------------------------------

def alert_desk() -> None:
    alerts = latest_alerts()
    if alerts.empty:
        st.info("No alerts in Snowflake yet: run the pipeline (make airflow-run).")
        return

    f1, f2 = st.columns(2)
    actions = f1.multiselect("Action", ["decline", "step_up", "review"], format_func=lambda a: ACTION_LABEL[a])
    all_reasons = sorted({r for rs in alerts["reason_list"] for r in rs})
    reasons = f2.multiselect("Reason", all_reasons, format_func=lambda r: REASON_NAMES.get(r, r))
    view = alerts
    if actions:
        view = view[view["action"].isin(actions)]
    if reasons:
        view = view[view["reason_list"].map(lambda rs: bool(set(rs) & set(reasons)))]
    view = view.reset_index(drop=True)

    k1, k2, k3, k4 = st.columns(4)        # counts follow the filters (bug 5)
    k1.metric("Alerts shown" + (" (filtered)" if actions or reasons else ""), len(view))
    k2.metric("🔴 Declines", int((view["action"] == "decline").sum()))
    k3.metric("🟠 Step-ups", int((view["action"] == "step_up").sum()))
    k4.metric("🟡 Reviews", int((view["action"] == "review").sum()))
    if view.empty:
        st.info("No alerts match the filters.")
        return

    left, right = st.columns([6, 5], gap="large")
    with left:
        st.subheader("Alerts")
        st.caption("Click a row to open it.")
        # The selection is remembered by alert_id, not row position (bugs 1-2): a new table per filter combination,
        # so a stale row number from another filter can never point at a different alert or past the end.
        table_key = "alerts:" + "|".join(actions) + "#" + "|".join(reasons)
        event = st.dataframe(table_view(view), hide_index=True, width="stretch",
                             height=min(600, 38 + 35 * len(view)),
                             on_select="rerun", selection_mode="single-row", key=table_key)
        rows = event.selection.rows
        if rows and rows[0] < len(view):
            st.session_state["selected_alert"] = view.loc[rows[0], "alert_id"]
    selected = st.session_state.get("selected_alert")
    if selected not in set(view["alert_id"]):
        selected = view.loc[0, "alert_id"]
    alert = view[view["alert_id"] == selected].iloc[0]

    with right:
        detail_panel(alert)


def detail_panel(alert: pd.Series) -> None:
    run = runner()
    rows = run("alert_detail", {"alert_id": alert["alert_id"]})
    d = dict(rows[0]) if rows else {}
    is_merchant = alert["alert_type"] == "merchant"
    reason_list = alert["reason_list"]

    st.subheader(f"{ACTION_LABEL.get(alert['action'], alert['action'])} · "
                 + ", ".join(REASON_NAMES.get(r, r) for r in reason_list))
    if is_merchant:
        where = [f"merchant {d.get('merchant_id') or alert['entity_id']}", ts(d.get("event_time") or alert["event_time"])]
    else:
        where = [money(d.get("amount")) if d.get("amount") is not None else None,
                 MCC_NAMES.get(str(d.get("mcc"))), (d.get("channel") or "").replace("_", "-") or None,
                 f"at {d['merchant_id']}" if d.get("merchant_id") else None,
                 f"card {d['card_id']}" if d.get("card_id") else None, ts(d.get("event_time") or alert["event_time"])]
    st.caption(" · ".join(w for w in where if w) + f"  \nAlert `{alert['alert_id']}`")

    st.markdown("**Why it fired**")
    for name, line in evidence(d or {"reasons": alert["reasons"]}):
        st.markdown(f"<div class='why'><b>{name}</b>{line}</div>", unsafe_allow_html=True)

    if is_merchant:          # merchant figures only: no single card (bug 3)
        m1, m2 = st.columns(2)
        m1.metric("Distinct cards probed", d.get("distinct_cards", "—"))
        m2.metric("Declined", f"{d['decline_share']:.0%}" if d.get("decline_share") is not None else "—")
    else:                    # 2 x 2 so values never get cut off (bug 7)
        m1, m2 = st.columns(2)
        m1.metric("Amount", money(d.get("amount")))
        m2.metric("vs usual spend", f"{d['amount_ratio']:.1f}×" if d.get("amount_ratio") is not None else "—")
        m3, m4 = st.columns(2)
        m3.metric("Card txns in 10 min", d.get("card_txns_10m") if d.get("card_txns_10m") is not None else "—")
        m4.metric("Model risk (shadow)", f"{d['model_score']:.0%}" if d.get("model_score") is not None else "not scored",
                  help="XGBoost score logged in shadow mode: it never changes the decision. 'not scored' = the stream "
                       "ran without a trained model (see the Performance tab).")
        if d.get("card_id"):
            with st.expander("Card's last 10 transactions"):
                recent = run("card_recent_txns", {"card_id": d["card_id"], "until": ts(d["event_time"])})
                if recent:
                    r = pd.DataFrame(recent)
                    r["event_time"] = r["event_time"].map(ts)
                    r["action"] = r["action"].map(ACTION_LABEL).fillna(r["action"])
                    r["mcc"] = r["mcc"].map(lambda m: MCC_NAMES.get(str(m), m))
                    st.dataframe(r, hide_index=True, width="stretch")

    disposition_box(alert["alert_id"])

    st.divider()
    if st.button("✨ Explain with AI", type="primary", width="stretch", key=f"explain:{alert['alert_id']}"):
        from explainer.explain import explain
        from explainer.llm import make_client, model_from_env, policy_from_env
        if DEMO:      # scripted answer, but the real lookups, number check and track record (explainer/demo_llm.py)
            from explainer.demo_llm import ScriptedClient
            st.caption("Demo mode: a scripted model answer (no OpenAI call). The number check below is real.")
            out = explain(alert["alert_id"], run, ScriptedClient())
        else:
            with st.spinner("The model can only run whitelisted queries; every number is checked…"):
                out = explain(alert["alert_id"], run, make_client(), model_from_env(), policy_from_env())
        show_explanation(out)

    with st.expander("Raw alert data"):
        clean = {k: (reasons_of(v) if k == "reasons" else ts(v) if k == "event_time" else v)
                 for k, v in d.items() if v is not None}
        st.json(clean)


def show_explanation(out) -> None:
    if out.status == "llm_unavailable":
        st.warning("The AI explanation isn't available right now (or OPENAI_API_KEY isn't set). The rule evidence above "
                   "is complete: you can decide without it.")
    else:
        st.markdown(out.explanation)
    if out.track_record:
        st.markdown(out.track_record)
    if out.status == "ungrounded":
        st.warning("Couldn't verify: " + "; ".join(out.unbacked_numbers + out.reliability_claims)
                   + ". Treat those parts with care.")
    elif out.status == "ok":
        st.markdown("<span class='verified'>✅ Every number was checked against the query results.</span>",
                    unsafe_allow_html=True)
    st.caption("Queries run: " + ", ".join(q.query for q in out.queries))


# ---- analyst feedback (#114) ---------------------------------------------------------------------------------

def current_disposition(alert_id: str) -> dict | None:
    if DEMO:
        return st.session_state.get("demo_dispositions", {}).get(alert_id)
    from explainer.queries import APP_DISPOSITION_GET, plain
    cur = connection().cursor()
    try:
        cur.execute(APP_DISPOSITION_GET, {"alert_id": alert_id})
        row = cur.fetchone()
        return {c[0].lower(): plain(v) for c, v in zip(cur.description, row)} if row else None
    finally:
        cur.close()


def save_disposition(alert_id: str, disposition: str, note: str) -> None:
    analyst = os.environ.get("ANALYST_NAME") or os.environ.get("SNOWFLAKE_USER") or "analyst"
    if DEMO:
        st.session_state.setdefault("demo_dispositions", {})[alert_id] = {
            "disposition": disposition, "note": note, "analyst": analyst, "decided_at": "just now"}
        performance.clear()
        return
    from explainer.queries import APP_DISPOSITION_SAVE
    cur = connection().cursor()
    try:
        cur.execute(APP_DISPOSITION_SAVE, {"alert_id": alert_id, "disposition": disposition, "note": note or None,
                                           "analyst": analyst})
    finally:
        cur.close()
    performance.clear()


def disposition_box(alert_id: str) -> None:
    """The analyst's verdict. Stored as a human label: evaluation only, never an input to scoring or the AI."""
    st.markdown("**Your decision**")
    now = current_disposition(alert_id)
    if now:
        st.caption(f"Recorded: {DISPOSITIONS.get(now['disposition'], now['disposition'])} by {now['analyst']} "
                   f"({ts(now['decided_at'])})" + (f" · “{now['note']}”" if now.get("note") else ""))
    note = st.text_input("Note (optional)", key=f"note:{alert_id}", placeholder="e.g. customer confirmed by phone")
    cols = st.columns(3)
    for col, (value, label) in zip(cols, DISPOSITIONS.items()):
        if col.button(label, key=f"disp:{value}:{alert_id}", width="stretch"):
            save_disposition(alert_id, value, note)
            st.rerun()


# ---- performance ---------------------------------------------------------------------------------------------

def performance_tab() -> None:
    p = performance()
    t = p["totals"].iloc[0] if not p["totals"].empty else None
    if t is None or not t["txns"]:
        st.info("No evaluation data yet: run dbt (make dbt-build).")
        return
    recall = t["fraud_caught"] / t["fraud_txns"] if t["fraud_txns"] else 0
    usd_recall = t["fraud_caught_usd"] / t["fraud_usd"] if t["fraud_usd"] else 0
    precision = (t["flagged"] - t["good_customers_flagged"]) / t["flagged"] if t["flagged"] else 0
    st.markdown(f"#### Rules v1 catch **{usd_recall:.0%}** of fraud dollars; **{precision:.0%}** of their flags are "
                f"fraud. Decisions within seconds (latency {PACED_LATENCY}, paced replay)")
    st.caption(f"Synthetic data at an inflated fraud rate (~1.5% vs a real 0.1-0.2%), with known but noisy labels "
               f"(EVAL schema, evaluation only: the scoring stream and the AI never see labels). All days "
               f"{ts(t['first_day'])[:10]} to {ts(t['last_day'])[:10]}, including the days v1's thresholds were set "
               "on, so this is in-sample for the rules: the held-out comparison below is the fair test. "
               "Per-transaction view: card-testing caught by merchant alerts isn't counted here.")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Fraud $ caught", f"{usd_recall:.0%}")
    c1.caption(f"{money(t['fraud_caught_usd'])} of {money(t['fraud_usd'])}")
    c2.metric("Fraud txns caught (recall)", f"{recall:.0%}")
    c2.caption(f"{int(t['fraud_caught']):,} of {int(t['fraud_txns']):,} · {int(t['fraud_txns'] - t['fraud_caught']):,} missed")
    c3.metric("Flag precision (all interventions)", f"{precision:.0%}")
    c3.caption(f"{int(t['flagged'] - t['good_customers_flagged']):,} of {int(t['flagged']):,} flagged txns were fraud")
    c4.metric("Good transactions flagged", f"{int(t['good_customers_flagged']):,}")
    c4.caption(f"{t['good_customers_flagged'] / t['txns']:.2%} of all {int(t['txns']):,} txns")

    a, b = st.columns(2)
    with a:
        st.markdown("**Precision per rule** (share of its hits that were fraud)")
        r = p["rules"].copy()
        r["reason"] = r["reason"].map(lambda x: REASON_NAMES.get(x, x))
        r["precision"] = r["precision"].map(lambda x: f"{x:.0%}")
        st.dataframe(r.rename(columns={"reason": "Rule", "hits": "Hits", "fraud_hits": "Fraud", "precision": "Precision"}),
                     hide_index=True, width="stretch")
    with b:
        st.markdown("**Recall per fraud pattern**")
        pt = p["patterns"].copy()
        pt["txn recall"] = (pt["caught"] / pt["fraud_txns"]).map(lambda x: f"{x:.0%}")
        pt["$ recall"] = (pt["caught_usd"] / pt["fraud_usd"]).map(lambda x: f"{x:.0%}")
        st.dataframe(pt[["fraud_pattern", "fraud_txns", "caught", "txn recall", "$ recall"]]
                     .rename(columns={"fraud_pattern": "Pattern", "fraud_txns": "Fraud txns", "caught": "Caught"}),
                     hide_index=True, width="stretch")

    if not p["daily"].empty:
        daily = p["daily"].set_index("event_date").astype(float)
        d1, d2 = st.columns(2)
        d1.markdown("**Daily share of fraud $ caught**")
        d1.line_chart(daily["dollar_recall"].rename("fraud $ caught"), height=220)
        d2.markdown("**Daily share of txns flagged** vs the 3% budget")
        import altair as alt
        flagged = daily["intervention_rate"].rename("flagged").reset_index()
        flagged["event_date"] = pd.to_datetime(flagged["event_date"])
        line = alt.Chart(flagged).mark_line().encode(
            x=alt.X("event_date:T", title=None),
            y=alt.Y("flagged:Q", title=None, axis=alt.Axis(format="%"),
                    scale=alt.Scale(domain=[0, max(0.035, float(flagged["flagged"].max()) * 1.1)])))
        budget = alt.Chart(pd.DataFrame({"y": [0.03]})).mark_rule(strokeDash=[6, 4], color="#d94f5c").encode(y="y:Q")
        d2.altair_chart(line + budget, width="stretch")

    model_comparison(p)
    analyst_summary(p["dispositions"])


def model_thresholds() -> dict | None:
    if DEMO:
        return {"decline": 0.93, "step_up": 0.75}
    try:
        with open(f"{MODEL}.meta.json") as f:
            return json.load(f)["thresholds"]
    except (OSError, KeyError, ValueError):
        return None


def model_comparison(p: dict) -> None:
    st.markdown("#### Rules vs XGBoost (shadow) on the same labels")
    c = p["compare"]
    th = model_thresholds()
    if c.empty or th is None:
        st.warning("No XGBoost shadow scores yet. Train the model (`make spark JOB=ml/train.py`), then "
                   "`make model-scores` and `make dbt-build`.")
        return
    c = c.copy()
    c["event_date"] = pd.to_datetime(c["event_date"])
    day = (c["event_date"] - c["event_date"].min()).dt.days + 1      # day 1 = first day of ALL txns (as in train.py)
    held_out = c[day >= TEST_FROM_DAY]
    if held_out.empty:
        st.warning(f"No data from day {TEST_FROM_DAY} on: nothing held out to compare on.")
        return
    model_flag = held_out["model_score"].astype(float) >= th["step_up"]   # unscored txn (NaN) = not flagged
    rows = {}
    for name, flag in (("Rules v1", held_out["intervened"].astype(bool)), ("XGBoost", model_flag),
                       ("Rules + XGBoost", held_out["intervened"].astype(bool) | model_flag)):
        fraud, amt = held_out["is_fraud"].astype(bool), held_out["amount"].astype(float)
        rows[name] = {"Fraud $ caught": f"{amt[flag & fraud].sum() / max(amt[fraud].sum(), 1):.0%}",
                      "Fraud txns caught": f"{(flag & fraud).sum() / max(fraud.sum(), 1):.0%}",
                      "Precision": f"{(flag & fraud).sum() / max(flag.sum(), 1):.0%}",
                      "Txns flagged": f"{flag.mean():.2%}"}
    st.dataframe(pd.DataFrame(rows).T, width="stretch")
    st.caption(f"Held-out days only (day {TEST_FROM_DAY} on, {len(held_out):,} txns; the model never trained on "
               f"them). Every txn counts, scored or not: a fraud the model never scored is a miss. XGBoost flags = "
               f"score ≥ {th['step_up']:.2f} (its step-up threshold). It runs in shadow mode: it doesn't decide yet. "
               "Merchant alerts are not counted for either side here (reports/rules_vs_model.md counts them).")


def analyst_summary(d: pd.DataFrame) -> None:
    st.markdown("#### Analyst decisions")
    if d.empty:
        st.caption("No decisions yet: open an alert and mark it ✅ / ❌ / ❔.")
        return
    counts = {r["disposition"]: int(r["alerts"]) for _, r in d.iterrows()}
    fraud, fp = counts.get("confirmed_fraud", 0), counts.get("false_positive", 0)
    a1, a2, a3 = st.columns(3)
    a1.metric("✅ Confirmed fraud", fraud)
    a2.metric("❌ False positives", fp)
    a3.metric("Analyst-confirmed precision", f"{fraud / (fraud + fp):.0%}" if fraud + fp else "—")
    st.caption("Human labels from this desk (RAW.ANALYST_DISPOSITIONS). Evaluation only: never fed to the rules, "
               "the model or the AI.")


# ---- page ----------------------------------------------------------------------------------------------------

st.title("🛡️ Fraud alert desk")
st.caption(("SAMPLE DATA (demo mode). " if DEMO else "")
           + "Synthetic transactions scored by the streaming rules.")
desk, perf = st.tabs(["Alerts", "Performance"])
with desk:
    alert_desk()
with perf:
    performance_tab()
