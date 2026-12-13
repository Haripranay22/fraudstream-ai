"""5.04 Fraud alert desk (#111): click an alert -> why it fired (from the data) -> optional AI explanation.

Run: make app        (Snowflake, http://localhost:8501)
     make app-demo   (built-in sample alerts, no Snowflake or OpenAI needed)
"""

from __future__ import annotations

import os

import pandas as pd
import streamlit as st
from dotenv import load_dotenv

from explainer.evidence import ACTION_LABEL, MCC_NAMES, REASON_NAMES, evidence, reasons_of

load_dotenv()
DEMO = os.environ.get("FRAUDSTREAM_DEMO") == "1"
st.set_page_config(page_title="Fraud alert desk", page_icon="🛡️", layout="wide")
st.markdown("""<style>
  .block-container {padding-top: 1.6rem; max-width: 1500px;}
  div[data-testid="stMetric"] {background: rgba(128,128,128,0.08); border-radius: 10px; padding: 10px 14px;}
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


@st.cache_data(ttl=60)
def latest_alerts() -> pd.DataFrame:
    if DEMO:
        from explainer.demo_data import ALERTS
        rows = ALERTS
    else:
        from explainer.queries import APP_LATEST_ALERTS, plain
        cur = connection().cursor()
        cur.execute(APP_LATEST_ALERTS)
        cols = [d[0].lower() for d in cur.description]
        rows = [{c: plain(v) for c, v in zip(cols, r)} for r in cur.fetchall()]
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["reason_list"] = df["reasons"].map(reasons_of)
    return df


def table_view(df: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "When": pd.to_datetime(df["event_time"]).dt.strftime("%b %d %H:%M"),
        "Action": df["action"].map(ACTION_LABEL).fillna(df["action"]),
        "Why": df["reason_list"].map(lambda rs: ", ".join(REASON_NAMES.get(r, r) for r in rs)),
        "Amount": df["amount"].map(lambda a: f"${a:,.2f}" if pd.notna(a) else "—"),
        "Card / merchant": df["entity_id"],
    })


# ---- page ----------------------------------------------------------------------------------------------------

st.title("🛡️ Fraud alert desk")
st.caption(("SAMPLE DATA (demo mode). " if DEMO else "")
           + "Synthetic transactions scored by the streaming rules. Click an alert to see why it fired.")

alerts = latest_alerts()
if alerts.empty:
    st.info("No alerts in Snowflake yet: run the pipeline (make airflow-run).")
    st.stop()

k1, k2, k3, k4 = st.columns(4)
k1.metric("Latest alerts", len(alerts))
k2.metric("🔴 Declines", int((alerts["action"] == "decline").sum()))
k3.metric("🟠 Step-ups", int((alerts["action"] == "step_up").sum()))
k4.metric("🟡 Reviews", int((alerts["action"] == "review").sum()))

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

left, right = st.columns([5, 6], gap="large")
with left:
    st.subheader(f"Alerts ({len(view)})")
    st.caption("Click a row to open it.")
    event = st.dataframe(table_view(view), hide_index=True, use_container_width=True,
                         height=min(600, 38 + 35 * len(view)),
                         on_select="rerun", selection_mode="single-row", key="alerts")
    picked = event.selection.rows[0] if event.selection.rows else 0

with right:
    if view.empty:
        st.info("No alerts match the filters.")
        st.stop()
    alert = view.iloc[picked]
    run = runner()
    rows = run("alert_detail", {"alert_id": alert["alert_id"]})
    d = rows[0] if rows else {}
    reason_list = alert["reason_list"]

    st.subheader(f"{ACTION_LABEL.get(alert['action'], alert['action'])} · "
                 + ", ".join(REASON_NAMES.get(r, r) for r in reason_list))
    where = [f"${d['amount']:,.2f}" if d.get("amount") is not None else None,
             MCC_NAMES.get(str(d.get("mcc")), None),
             d.get("channel", "").replace("_", "-") if d.get("channel") else None,
             f"at {d['merchant_id']}" if d.get("merchant_id") else None,
             str(d.get("event_time") or alert["event_time"])]
    st.caption(" · ".join(w for w in where if w) + f"  \nAlert `{alert['alert_id']}`")

    st.markdown("**Why it fired**")
    for name, line in evidence(d or {"reasons": alert["reasons"]}):
        st.markdown(f"<div class='why'><b>{name}</b>{line}</div>", unsafe_allow_html=True)

    m1, m2, m3, m4 = st.columns(4)
    amt = d.get("amount")
    m1.metric("Amount", "—" if amt is None else (f"${amt:,.0f}" if amt >= 1000 else f"${amt:,.2f}"))
    m2.metric("vs usual spend", f"{d['amount_ratio']:.1f}×" if d.get("amount_ratio") is not None else "—")
    m3.metric("Card txns, 10 min", d.get("card_txns_10m") if d.get("card_txns_10m") is not None else "—")
    m4.metric("Model risk (shadow)", f"{d['model_score']:.0%}" if d.get("model_score") is not None else "—",
              help="XGBoost score logged in shadow mode: it does not change the decision.")

    if d.get("card_id"):
        with st.expander("Card's last 10 transactions", expanded=False):
            recent = run("card_recent_txns", {"card_id": d["card_id"], "until": str(d["event_time"])[:19]})
            if recent:
                r = pd.DataFrame(recent)
                r["action"] = r["action"].map(ACTION_LABEL).fillna(r["action"])
                r["mcc"] = r["mcc"].map(lambda m: MCC_NAMES.get(str(m), m))
                st.dataframe(r, hide_index=True, use_container_width=True)

    st.divider()
    if st.button("✨ Explain with AI", type="primary", use_container_width=True):
        if DEMO:
            st.info("Demo mode: the AI explanation needs Snowflake + OPENAI_API_KEY (run `make app`).")
        elif not os.environ.get("OPENAI_API_KEY"):
            st.error("Add OPENAI_API_KEY to .env, then restart the app.")
        else:
            from openai import OpenAI

            from explainer.explain import DEFAULT_MODEL, explain
            with st.spinner("The model can only run whitelisted queries; every number is checked…"):
                out = explain(alert["alert_id"], run, OpenAI(), os.environ.get("OPENAI_MODEL", DEFAULT_MODEL))
            st.markdown(out["answer"])
            if out["ungrounded"]:
                st.warning(f"Not found in any query result: {', '.join(out['ungrounded'])}. Treat with care.")
            else:
                st.markdown("<span class='verified'>✅ Every number was checked against the query results.</span>",
                            unsafe_allow_html=True)
            st.caption("Queries the AI ran: " + ", ".join(q["query"] for q in out["queries"]))

    with st.expander("Raw alert data"):
        st.json({k: v for k, v in d.items() if v is not None})
