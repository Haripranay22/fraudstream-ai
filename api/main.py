"""The API (#125): explain an alert, record the analyst's decision.

Run: make api        (Snowflake + OpenAI, docs at http://localhost:8000/docs)
     make api-demo   (built-in sample alerts, no Snowflake or OpenAI)

Endpoints are plain `def`, not `async def`: Snowflake and OpenAI calls block, so FastAPI runs each request in a thread.
"""

from __future__ import annotations

import logging
import os
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Response

from api.dispositions import Disposition, DispositionIn, DispositionStore, MemoryDispositions, SnowflakeDispositions
from explainer import demo_data
from explainer.explain import AlertNotFound, ExplainResult, Lookups, explain, find_alert
from explainer.llm import make_client, model_from_env, policy_from_env
from explainer.queries import SnowflakeRunner

logging.basicConfig(format="%(message)s")
logging.getLogger("explainer").setLevel(logging.INFO)      # one JSON line per model call and per explanation

app = FastAPI(title="fraudstream-ai", description="Explains fraud alerts and records analyst decisions.")
demo_dispositions = MemoryDispositions()


# ---- dependencies: what tests and demo mode replace ----------------------------------------------------------

def is_demo() -> bool:
    return os.environ.get("FRAUDSTREAM_DEMO") == "1"


def get_connection():
    """One Snowflake connection per request (None in demo mode). Costs a second or so, but never goes stale."""
    if is_demo():
        yield None
        return
    import snowflake.connector

    from loader.kafka_to_snowflake import connect
    try:
        con = connect()
    except (snowflake.connector.Error, SystemExit) as e:      # connect() exits when .env has no credentials
        raise HTTPException(503, "Snowflake is not reachable") from e
    try:
        yield con
    finally:
        con.close()


def get_query_runner(con=Depends(get_connection)):
    return demo_data.runner if con is None else SnowflakeRunner(con)


def get_llm_client():
    if is_demo():         # scripted answers; the lookups and number check are real (explainer/demo_llm.py)
        from explainer.demo_llm import ScriptedClient
        return ScriptedClient()
    return make_client()


def get_disposition_store(con=Depends(get_connection)) -> DispositionStore:
    return demo_dispositions if con is None else SnowflakeDispositions(con)


# ---- endpoints -----------------------------------------------------------------------------------------------

@app.get("/health")
def health() -> dict[str, str]:
    """Is the process up? It doesn't check Snowflake or OpenAI: restarting the API wouldn't fix those."""
    return {"status": "ok", "mode": "demo" if is_demo() else "live"}


@app.post("/alerts/{alert_id}/explain")
def explain_alert(alert_id: str, run_query=Depends(get_query_runner), client=Depends(get_llm_client)) -> ExplainResult:
    """200 even when the model is down: `status` says so, and the rule evidence is complete either way."""
    try:
        return explain(alert_id, run_query, client, model_from_env(), policy_from_env())
    except AlertNotFound as e:
        raise HTTPException(404, f"no such alert: {alert_id}") from e


@app.post("/alerts/{alert_id}/disposition", status_code=201)
def record_disposition(alert_id: str, body: DispositionIn, response: Response,
                       idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
                       run_query=Depends(get_query_runner),
                       store: DispositionStore = Depends(get_disposition_store)) -> Disposition:
    """201 when recorded, 200 when this Idempotency-Key was already used for the same decision (nothing is added)."""
    try:
        find_alert(alert_id, Lookups(run_query))
    except AlertNotFound as e:
        raise HTTPException(404, f"no such alert: {alert_id}") from e

    saved, created = store.save_once(idempotency_key, alert_id, body)
    if saved.alert_id != alert_id or DispositionIn(**saved.model_dump()) != body:
        raise HTTPException(409, "this Idempotency-Key was already used for a different decision")
    if not created:
        response.status_code = 200
    return saved
