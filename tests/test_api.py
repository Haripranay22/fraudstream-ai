"""The API end to end over HTTP, with fakes for Snowflake and OpenAI swapped in through FastAPI's dependencies."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api import main
from api.dispositions import MemoryDispositions
from explainer import demo_data
from explainer.llm import RetryPolicy
from tests.fakes import ALERT_ID, GOOD_ANSWER, FakeLLM, run_query, timeout_error

EXPLAIN = f"/alerts/{ALERT_ID}/explain"
DISPOSITION = f"/alerts/{ALERT_ID}/disposition"
CONFIRMED = {"decision": "confirmed", "analyst": "sam", "note": "customer called"}


@pytest.fixture
def store():
    return MemoryDispositions()


@pytest.fixture
def api(store, monkeypatch):
    monkeypatch.setattr(main, "policy_from_env", lambda: RetryPolicy(backoff_s=0))      # no real waiting
    use_llm(FakeLLM(GOOD_ANSWER))
    main.app.dependency_overrides[main.get_query_runner] = lambda: run_query
    main.app.dependency_overrides[main.get_disposition_store] = lambda: store
    yield TestClient(main.app)
    main.app.dependency_overrides.clear()


def use_llm(client) -> None:
    main.app.dependency_overrides[main.get_llm_client] = lambda: client


def test_health(api):
    assert api.get("/health").json()["status"] == "ok"


def test_explain_returns_the_typed_result(api):
    r = api.post(EXPLAIN)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok" and body["explanation"] == GOOD_ANSWER and body["unbacked_numbers"] == []
    assert {"attempts", "latency_ms", "model", "evidence", "track_record"} <= set(body)


def test_model_down_is_still_a_200_with_the_rule_evidence(api):
    use_llm(FakeLLM(timeout_error()))
    r = api.post(EXPLAIN)
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "llm_unavailable" and body["explanation"] is None and body["attempts"] == 3
    assert body["reasons"] == ["AMOUNT_5X_NORM"] and body["evidence"]


def test_unknown_alert_is_404_on_both_endpoints(api, store):
    assert api.post("/alerts/txn:nope/explain").status_code == 404
    r = api.post("/alerts/txn:nope/disposition", json=CONFIRMED, headers={"Idempotency-Key": "k1"})
    assert r.status_code == 404 and store.rows == {}


def test_same_decision_posted_twice_is_stored_once(api, store):
    first = api.post(DISPOSITION, json=CONFIRMED, headers={"Idempotency-Key": "k1"})
    again = api.post(DISPOSITION, json=CONFIRMED, headers={"Idempotency-Key": "k1"})
    assert (first.status_code, again.status_code) == (201, 200)
    assert first.json() == again.json() and len(store.rows) == 1


def test_a_changed_mind_is_a_new_decision_not_a_repeat(api, store):
    api.post(DISPOSITION, json={**CONFIRMED, "decision": "unsure"}, headers={"Idempotency-Key": "k1"})
    assert api.post(DISPOSITION, json=CONFIRMED, headers={"Idempotency-Key": "k2"}).status_code == 201
    assert [d.decision for d in store.rows.values()] == ["unsure", "confirmed"]


def test_a_key_reused_for_a_different_decision_is_409(api, store):
    api.post(DISPOSITION, json=CONFIRMED, headers={"Idempotency-Key": "k1"})
    r = api.post(DISPOSITION, json={**CONFIRMED, "decision": "unsure"}, headers={"Idempotency-Key": "k1"})
    assert r.status_code == 409 and [d.decision for d in store.rows.values()] == ["confirmed"]


def test_bad_requests_are_rejected_before_anything_is_stored(api, store):
    key = {"Idempotency-Key": "k1"}
    assert api.post(DISPOSITION, json={**CONFIRMED, "decision": "maybe"}, headers=key).status_code == 422
    assert api.post(DISPOSITION, json={"decision": "unsure"}, headers=key).status_code == 422       # no analyst
    assert api.post(DISPOSITION, json=CONFIRMED).status_code == 422                                 # no key
    assert store.rows == {}


def test_demo_mode_needs_no_snowflake_and_no_openai(monkeypatch):
    monkeypatch.setenv("FRAUDSTREAM_DEMO", "1")
    monkeypatch.setattr(main, "demo_dispositions", MemoryDispositions())
    client, alert_id = TestClient(main.app), demo_data.ALERTS[0]["alert_id"]
    body = client.post(f"/alerts/{alert_id}/explain").json()
    assert body["status"] == "ok" and "1,943 km/h" in body["explanation"] and "1,943 km/h" in body["evidence"][0]["detail"]
    r = client.post(f"/alerts/{alert_id}/disposition", json=CONFIRMED, headers={"Idempotency-Key": "k1"})
    assert r.status_code == 201


def test_snowflake_down_is_a_503(monkeypatch):
    import loader.kafka_to_snowflake as loader

    monkeypatch.delenv("FRAUDSTREAM_DEMO", raising=False)

    def no_credentials():
        raise SystemExit("missing SNOWFLAKE_ACCOUNT in .env")

    monkeypatch.setattr(loader, "connect", no_credentials)
    assert TestClient(main.app).post(EXPLAIN).status_code == 503
