"""5.04 analyst page (#111): alert queue -> pick one -> facts + AI explanation.

Run: make app   (= streamlit run explainer/app.py), then open http://localhost:8501
"""

from __future__ import annotations

import json
import os

import streamlit as st
from dotenv import load_dotenv

from explainer.explain import DEFAULT_MODEL, explain
from explainer.queries import APP_LATEST_ALERTS, SnowflakeRunner, plain

load_dotenv()
st.set_page_config(page_title="fraudstream: alert explainer", layout="wide")


@st.cache_resource
def connection():
    from loader.kafka_to_snowflake import connect
    return connect()


@st.cache_data(ttl=60)
def latest_alerts() -> list[dict]:
    cur = connection().cursor()
    cur.execute(APP_LATEST_ALERTS)
    cols = [d[0].lower() for d in cur.description]
    return [{c: plain(v) for c, v in zip(cols, r)} for r in cur.fetchall()]


st.title("Alert explainer")
st.caption("Synthetic data. The AI may only use numbers returned by whitelisted SQL queries; "
           "every number is checked before it's shown.")

alerts = latest_alerts()
if not alerts:
    st.info("No alerts in Snowflake yet: run the pipeline (make airflow-run).")
    st.stop()

left, right = st.columns([2, 3])
with left:
    st.subheader("Latest alerts")
    st.dataframe(alerts, use_container_width=True, hide_index=True, height=420)
    labels = [f"{a['action']:8} {a['event_time']}  {a['alert_id']}" for a in alerts]
    choice = st.selectbox("Alert", range(len(alerts)), format_func=lambda i: labels[i])

with right:
    alert = alerts[choice]
    run = SnowflakeRunner(connection())
    detail = run("alert_detail", {"alert_id": alert["alert_id"]})
    st.subheader(f"{alert['action'].upper()}: {', '.join(json.loads(alert['reasons']) if isinstance(alert['reasons'], str) else alert['reasons'])}")
    if detail:
        st.json({k: v for k, v in detail[0].items() if v is not None}, expanded=False)
    if st.button("Explain this alert", type="primary"):
        if not os.environ.get("OPENAI_API_KEY"):
            st.error("Add OPENAI_API_KEY to .env, then restart the app.")
            st.stop()
        from openai import OpenAI
        with st.spinner("Asking the model (it can only run whitelisted queries)..."):
            out = explain(alert["alert_id"], run, OpenAI(), os.environ.get("OPENAI_MODEL", DEFAULT_MODEL))
        if out["ungrounded"]:
            st.warning(f"Numbers not found in any query result were removed or flagged: {out['ungrounded']}")
        st.markdown(out["answer"])
        st.caption("Queries used: " + ", ".join(f"{q['query']} ({q['rows']} rows)" for q in out["queries"]))
