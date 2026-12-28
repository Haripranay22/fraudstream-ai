# fraudstream-ai

Real-time card fraud detection: Kafka → Spark Structured Streaming → Snowflake/dbt → Airflow, with an LLM analyst assistant that explains alerts using only SQL-verified numbers.

Status: complete and runs locally in Docker; verified end to end on a real Snowflake account. AWS deployment was scoped out (#127). Design decisions: [PROGRESS.md](PROGRESS.md) (#1-#128), plan: [ROADMAP.md](ROADMAP.md).

## What it does

Every transaction is scored seconds after it arrives. Rules with reason codes decide (allow / step-up / review / decline); an XGBoost model scores in shadow mode as a second opinion. Alerts land in an analyst desk where an LLM explains *why* an alert fired, but it can only use numbers from whitelisted, read-only queries, and a number check flags anything it can't back up. The LLM never decides, never writes SQL and never sees fraud labels.

```mermaid
flowchart LR
  G[Synthetic generator<br/>5 fraud patterns + look-alikes] -->|transactions.raw| K[(Kafka)]
  G -->|fraud.labels<br/>eval only| K
  K --> S[Spark Structured Streaming<br/>validate · dedupe · watermark<br/>stateful rules + XGBoost shadow]
  S -->|transactions.scored · alerts| K
  K -->|loader| SF[(Snowflake RAW)]
  SF --> D[dbt: STAGING → MARTS<br/>EVAL = labels, evaluation only]
  A[Airflow daily DAG] -.orchestrates.-> S
  A -.-> SF
  A -.-> D
  D --> UI[Alert desk + API<br/>Streamlit · FastAPI]
  UI <-->|whitelisted queries<br/>+ number check| L[LLM explainer]
```

**Results** (held-out days 29–42, synthetic data, noisy labels):

| | rules v1 | XGBoost (shadow) | rules + model |
|---|---|---|---|
| Fraud $ caught | 65% | 72% | 75% |
| Cost vs no system | −51% | −67% | −70% |
| Meets operating limits | yes | no | no |

Why the model isn't promoted, why account takeover is caught 0% by design, and what the numbers can't tell you: see [Stage 2](#stage-2-spark-scoring--xgboost) and [docs/decisioning_design.md](docs/decisioning_design.md).

**Design choices worth a look:** labels on a separate topic so they can't leak into scoring (enforced by a dbt test); event-time watermark and first-copy-wins dedupe for at-least-once delivery; a backfill that scores what the stream dropped as too late; costs and limits defined before any threshold was tuned (#62); harder data with look-alike legit traffic and noisy chargeback labels so the results aren't flattering (#116); an explicit LLM failure policy (#124).

> Numbers are from the full re-run on the harder dataset (#116, #117, #120: look-alike legit traffic, account takeover, noisy labels), 2026-12-15, unless marked otherwise.

## Demo walkthrough

![Walkthrough: alert desk, AI explanation, analyst decision, performance](docs/demo/walkthrough.gif)

[Full video (MP4, 28 s)](docs/demo/walkthrough.mp4) · recorded from `make app-demo`: built-in sample alerts, and a scripted model answer instead of an OpenAI call. The lookups, number check and track record are the real code.

| Step | |
|---|---|
| **1. Alert queue.** Every non-allow decision from the stream lands here, newest first. The open alert shows *why it fired* with the rule's own numbers. | ![Alert desk](docs/demo/01_alert_desk.png) |
| **2. Explain with AI.** The explanation uses only numbers from whitelisted queries; the check turns green only if every figure matches. The rule's track record is written by code, not the model. | ![AI explanation, impossible travel](docs/demo/02_ai_explanation_travel.png) |
| **3. Another rule, other lookups.** For velocity the code also pulls the card's recent transactions before the model writes anything. | ![AI explanation, velocity](docs/demo/03_ai_explanation_velocity.png) |
| **4. Card testing.** 4 tiny charges, 2 declined → decline. The shadow model agrees (99%) but doesn't decide. | ![Card testing alert](docs/demo/04_card_testing_alert.png) |
| **5. Analyst decision.** Confirmed / false positive / unsure, with a note. Stored for evaluation only: never fed back into rules, model or AI. | ![Analyst decision recorded](docs/demo/05_analyst_decision.png) |
| **6. Performance.** Dollars caught, precision per rule, recall per pattern, daily flag rate against the 3% budget. Account takeover shows 0%, by design. | ![Performance tab](docs/demo/06_performance.png) |
| **7. Rules vs model on held-out days** and the analyst-confirmed precision. | ![Rules vs XGBoost](docs/demo/07_performance_rules_vs_model.png) |

The screenshots show sample data (`explainer/demo_data.py`); the real results are in the table above.

**8. The same over HTTP** (`make api-demo`), real output:
```text
$ curl -X POST localhost:8000/alerts/txn:48e430af-.../explain
{ "status": "ok", "action": "decline", "reasons": ["IMPOSSIBLE_TRAVEL"],
  "explanation": "Declined for impossible travel. This in-store fuel purchase of $64.80 happened 1,507 km from
                  the card's previous in-store purchase, which implies a speed of about 1,943 km/h, ...",
  "track_record": "Rule track record: IMPOSSIBLE_TRAVEL hits were fraud 89.2% of the time (91 of 102) on this synthetic data.",
  "unbacked_numbers": [], "attempts": 1, "queries": ["alert_detail", "rule_definitions", "rule_track_record"] }

$ curl -X POST .../disposition -H 'Idempotency-Key: 7f3a' -d '{"decision": "confirmed", ...}'   → HTTP 201 (stored)
$ (the same request again)                                                                    → HTTP 200 (same record, nothing new stored)
```

## Quickstart

See it in 1 minute (sample data, no Kafka/Snowflake/OpenAI):
```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt      # Windows: .venv\Scripts\pip install -r requirements.txt
make app-demo                                   # http://localhost:8501
```

Full pipeline needs: Python 3.11+ (tested on 3.13; the containers use 3.10), Docker Desktop (WSL2 on Windows), GNU make (Windows: `winget install ezwinports.make`), and on Windows Git Bash at `C:/Program Files/Git` (used by `make topics`). Stage 3+ needs a Snowflake account (trial works) and Stage 5 an OpenAI key, both in `.env` (copy `.env.example`).

## Stage 1: generator + Kafka

```
generator (simulated clock)          Kafka (KRaft, 1 broker, 3 partitions per topic)
  customers, cards, merchants   ──►  transactions.raw   key = card_id   (no labels, ever)
  legit traffic + 5 attacks     ──►  fraud.labels       key = txn_id    (training/eval only)
                                     transactions.scored, alerts        (Stage 2)
                                          │
                     tests/consume_check.py: reads both back, joins on txn_id, checks
```

**Run it**
```bash
make up && make topics      # Kafka + Kafka UI (localhost:8080), 4 topics
make produce                # ~185k txns + their fraud labels, 42 simulated days (or: python -m generator.producer, paced ~101 min)
make check                  # counts, fraud rate per pattern, 7 checks; exit 0 = all pass
make test                   # host tests, no Kafka or Spark needed
make spark                  # Stage 2: Spark 4.0 in Docker reads transactions.raw (smoke job; Spark UI localhost:4040)
make spark JOB=streaming/ingest.py   # parse + validate + dedupe -> data/ingest/, bad rows -> data/quarantine/
make spark JOB=streaming/profiles.py # nightly customer/category spend profiles -> data/profiles/
make spark JOB=streaming/score_stream.py # rules -> transactions.scored (every txn) + alerts
make check-scored           # read scored + alerts back, 10 contract checks
make spark-test             # Spark + pandas tests in the container
```

**Delivery guarantees.** The producer uses `acks=all` and idempotence, so retries inside one run never duplicate a message. With one broker (replication factor 1), `acks=all` adds no durability locally; the setting is there for a real cluster. A producer restart resends everything with the same `txn_id`s, so delivery is at-least-once. Downstream dedupes on `txn_id` (the check, Spark ingest and dbt staging all keep the first copy). The consumer commits only after a passing report, so a crash means a re-read, never a skip. Nothing here is exactly-once.

**Verified** (seed 42, 42-day config, clean topics, 2026-12-15): 186,698 raw + 2,831 labels, 1.52% labeled fraud, all 7 checks pass. (2026-11-27, pre-#116 data: Spark smoke job read all 185,571 in 10 micro-batches. Stage 1, 14-day config: 60,589 raw + 910 labels.)

**Failure behavior** (break experiments, [PROGRESS.md](PROGRESS.md) → Break log):
- (14-day runs) Broker down 31 s mid-produce: deliveries paused, then all 61,499 landed; 0 lost, 0 duplicates.
- Laptop asleep > 5 min mid-produce: 15,256 messages timed out (counted, exit 1); re-running duplicated what had landed (108k raw for a 60.6k run), which the check dedupes.
- Consumer killed before commit: offsets didn't move; the next run waited 42 s for the dead member's session to expire, then re-read everything.
- 3 → 4 partitions: 76% of keys moved partition, so per-card order breaks. Partition counts are fixed up front.

**Not done (on purpose):** single broker, JSON without a schema registry, no consumer-lag monitoring, no dead-letter topic.

## Stage 2: Spark scoring + XGBoost

```
transactions.raw ──► ingest.py: explicit schema, validation ──► data/quarantine/ (bad messages + reason)
                     10-min watermark on event_time, dedupe on txn_id
                          │
       profiles.py ──► nightly spend snapshot per customer × category (days before D only)
                          │  stream-static join
                          ▼
             score_stream.py: per-card state in Spark (applyInPandasWithState)
               rules v1: velocity · impossible travel · amount spike · card testing (card + merchant)
               reason codes → action (allow / review / step_up / decline, #62)
               XGBoost shadow score (logged, never decides yet)
                          │ foreachBatch: one stateful pass, two sinks
                          ├──► transactions.scored  (every txn, key card_id)
                          └──► alerts               (every non-allow txn + merchant alerts)
evaluation/ + ml/: read the topics + fraud.labels → reports/
```

**Run it** (after Stage 1's `make up && make topics && make produce`; to start over from scratch, `make clean` first, then all of Stage 1 again)
```bash
make spark JOB=streaming/ingest.py ARGS=--reset     # clean txns -> data/ingest/
make spark JOB=streaming/profiles.py                # nightly snapshots -> data/profiles/
make spark JOB=streaming/score_stream.py ARGS=--reset   # -> transactions.scored + alerts
make check-scored                                   # 10 contract checks on both topics
make spark JOB=evaluation/rules_eval.py             # reports/rules_v1.md + threshold sweep
make spark JOB=ml/train.py                          # data/models/xgb-v1 (then re-run score_stream for shadow scores)
make spark JOB=evaluation/compare.py                # reports/rules_vs_model.md
```

**Results** on days 29–42 (synthetic data, one seed). The model was trained and thresholded on earlier days only; rules v1's thresholds were set looking at all days, so its column is partly in-sample (it flatters the rules):

| | rules v1 | XGBoost | rules + model |
|---|---|---|---|
| Fraud $ caught | 65% | 72% | 75% |
| Fraud txns caught | 41% | 69% | 72% |
| Cost vs no system (assumed costs: #62, #93) | −51% | −67% | −70% |
| Txns intervened | 1.1% | 2.3% | 2.7% |
| Meets the operating limits (#62) | yes | no (step-up 6.5 FP per fraud > 5) | no |

Measured against the *noisy* labels, as a real team would (5% of attacks never reported, some disputes are not fraud). Account takeover: 0% caught by everything, as designed (no login/device signals). Impossible travel: only ~29% of its $ caught, because slow attacks stay under 900 km/h and the false disputes filed under it can't be caught. Before the harder data, the same table read 64% / 89% / 90%: the model's lead shrank most, because the look-alikes took away its easy signals. Details: [reports/rules_vs_model.md](reports/rules_vs_model.md).

**How to read it:** the model *recovers the generator's injected patterns*; it is not evidence about real fraud. At 1.5% oversampled fraud (#28), precision and false alarms per fraud look ~10× better than they would at a real 0.1–0.2%. Costs rest on assumed unit costs and an assumed 80% step-up stop rate; the ranking holds at 60% and 100% too (`reports/rules_vs_model.md`). No confidence intervals (one seed, ~40–50 attacks per pattern on test days).

So the model runs in **shadow mode**: its score is logged on every txn, the rules still decide. Rules + merchant alerts catch card testing the model can't see (one txn per card); the model catches velocity bursts the rules miss (77% vs 50% of their $). Latency, Kafka in → start of the scoring micro-batch: **p50 5.4 s, p95 8.3 s** on one laptop-sized container at ~26 txn/s with 5 s triggers (the batch's own ~1–3 s of work comes on top): near-real-time post-authorization, not inline auth (#63).

**Failure behavior:** Spark killed mid-stream and restarted → identical decisions to a clean run (checkpoint = offsets log + commits log + state store). A full re-produce is dropped by the watermark, not double-scored. A far-future `event_time` is quarantined instead of pushing the watermark ahead and silently dropping everything after it. Delivery to Kafka is at-least-once; consumers keep the first copy per `txn_id` / `alert_id`.

## Stage 3: Snowflake + dbt

```
local Kafka ──► make load (loader/kafka_to_snowflake.py)
                 new messages -> gzip JSON files named by offset range -> PUT @RAW.KAFKA_STAGE -> COPY INTO
                          ▼
Snowflake  RAW      KAFKA_TRANSACTIONS · KAFKA_LABELS · KAFKA_SCORED · KAFKA_ALERTS   (JSON as received)
                    MODEL_SCORES (XGBoost shadow scores) · ANALYST_DISPOSITIONS (alert desk buttons)
           STAGING  typed views, first copy per id wins, invalid messages kept apart (+ stg_model_scores, stg_dispositions)
           MARTS    fct_transactions · fct_alerts · dim_cards · dim_merchants · rpt_reconciliation   (no labels)
           EVAL     eval_transactions · eval_daily_kpis · eval_rule_performance   (labels: evaluation only)
```

**Run it** (once: `snowflake/setup.sql` in a Snowsight worksheet as ACCOUNTADMIN; `.env` from `.env.example`)
```bash
make load        # Kafka -> RAW (safe to re-run: resumes after what Snowflake already has)
make dbt-build   # build + test all models (or run the dbt/ project inside Snowflake Workspaces)
```

**Verified** (trial account): RAW = Kafka for all 4 topics (2026-12-15: 186,698 / 2,831 / 186,698 / 1,894); `dbt build` 15 models + 39 tests pass, including a test that fails if a label column appears anywhere but EVAL and stg_labels. Kafka keeps scored txns and alerts only 7 days, so the load must run at least weekly; the DAG runs it daily (#101).

## Stage 4: Airflow

```
fraudstream_daily (@daily, one run at a time, 1 retry)
  ingest ─► profiles ─► score ─► backfill ─► load_snowflake ─► model_scores ─► dbt_build
  (Spark, incremental from checkpoints)  (rules on missed txns) (Kafka → RAW)   (models + tests)
```
One container (`docker/orchestrator.Dockerfile`: Spark + Airflow + dbt + Kafka/Snowflake clients) runs every step with the same command you'd run by hand.

```bash
make airflow-up      # Airflow UI: http://localhost:8081 (no login locally)
make airflow-run     # trigger one run now (it also runs daily)
make airflow-down
```
**Verified** (owner's laptop): all 7 tasks green on the harder data (2026-12-15); the first green run took 1 min 39 s (2026-12-13, 6 tasks, before `model_scores`, #113), Snowflake included. Failures retry once, then land in `data/pipeline_failures.log`. The backfill scores any txn the stream dropped as too late, and re-sends any alert a crash left unsent; a re-run sends nothing.

## Stage 5: AI alert explainer

```
analyst picks an alert ──► code runs the lookups every explanation needs (whitelisted queries): the alert, the fired
                                     │  rules' definitions, the card's recent txns (velocity / card testing)
                                     ▼
                            OpenAI explains the evidence; may call 5 whitelisted tools for more (never writes SQL)
                                     ▼
                            number check: every number must match a query result (else one retry, else flagged)
                                     ▼
                            code adds the fired rule's track record (EVAL aggregate): the AI may not judge reliability (#123)
```
```bash
make explain ALERT="txn:PASTE-TXN-ID"   # one alert in the terminal
make app                          # fraud alert desk: http://localhost:8501
make app-demo                     # the same page on built-in sample alerts (no Snowflake/OpenAI)
make spark JOB=ml/train.py && make model-scores && make dbt-build   # XGBoost shadow scores for every txn
```
Each alert can be marked ✅ confirmed fraud / ❌ false positive / ❔ unsure (stored in Snowflake, evaluation only). The Performance tab shows recall, precision, missed fraud, rules vs XGBoost on held-out days, and analyst-confirmed precision.
Screenshots of every step: [Demo walkthrough](#demo-walkthrough).
The model never writes SQL and never sees a transaction's fraud label. Needs `OPENAI_API_KEY` (and optionally `OPENAI_MODEL`) in `.env`.

### API

The same explainer over HTTP (FastAPI, `api/`), for a tool that isn't the alert desk.
```bash
make api-demo        # sample alerts, no Snowflake/OpenAI; docs at http://localhost:8000/docs
make api             # Snowflake + OpenAI (or in Docker: docker compose --profile api up --build api)

ALERT=txn:48e430af-d42f-484c-acdf-e7c493b291df      # a sample alert (demo mode)
curl localhost:8000/health
curl -X POST localhost:8000/alerts/$ALERT/explain
curl -X POST localhost:8000/alerts/$ALERT/disposition -H 'Idempotency-Key: 7f3a' \
     -H 'Content-Type: application/json' -d '{"decision": "confirmed", "analyst": "sam", "note": "customer called"}'
```
**When the model fails** (`explainer/llm.py`, #124):
- Each call gets 20 s, a whole explanation 45 s of model time. The SDK's hidden retries are off.
- Timeouts, connection errors, 429 and 5xx: up to 3 tries, waiting about 1 s then 2 s, with jitter. Other 4xx: no retry.
- Still no answer: HTTP 200 with `status: "llm_unavailable"`, the rule reasons, evidence and track record, and no AI text.
- A number no query supports: one correction, then `status: "ungrounded"` with the numbers listed. A person always decides.
- Repeating a decision with the same `Idempotency-Key` returns the first record (200, not 201) and stores nothing new.

Limits: no login (local use only), and one API process (Snowflake can't enforce a unique key, #126).

## Synthetic data

All data is synthetic, made by `generator/` (run `python -m generator.patterns` for a sample). Same seed + same `generator/config.yaml` = same dataset.

**Fraud prevalence is intentionally elevated.** About 1.5% of transactions are fraud, versus roughly 0.1–0.2% in real card portfolios. That gives each pattern enough examples to train and evaluate on. Results here should not be read as real-world rates, and a re-weighted real-world-rate view is planned.

### Fraud patterns
| Pattern | What happens |
|---|---|
| `velocity_burst` | A stolen card makes 5–10 high-normal-sized purchases (1–1.6× usual) 15–90 s apart, mostly online |
| `impossible_travel` | A cloned card is used in a store ≥ 1,000 km from where the real card was just used, 10–120 min later (the slowest are under the 900 km/h rule, so not every one is catchable) |
| `amount_spike` | One purchase at 4–12× what the customer normally spends in that category |
| `card_testing` | Tiny probes with heavy declines: several on one card (sometimes followed by a cash-out), or many cards at one merchant |
| `account_takeover` | A stolen login: 3–6 normal-sized online purchases in the victim's usual categories, 20–120 min apart. Matches no rule on purpose (#116) |

Legit traffic includes look-alikes for each pattern: rapid purchase sprees, real trips, 2–5× splurges (some up to 12×), 3% declines, and since #116 shared cards used in another city, subscription billing-day bursts and once-a-year 8–20× big buys. Labels are noisy like real chargebacks: 5% of attacks are never reported and some legit txns are disputed as fraud (#116). 2% of all transactions arrive late, fraud and legit alike. No single field identifies fraud on its own; `tests/test_patterns.py` checks this.

### What gets published
- **`transactions.raw`**: `txn_id, card_id, customer_id, merchant_id, mcc, amount, currency, channel, lat, lon, status, event_time`. `lat`/`lon` are the merchant's location (null online). Times are ISO-8601 UTC.
- **`fraud.labels`**: `txn_id, fraud_pattern, attack_id, attack_seq, label_time`. One label per *reported* fraudulent transaction (see noisy labels above); `attack_id` groups the transactions of one attack.

**Hidden generator metadata** never leaves the generator: spend profiles, behavior profiles, merchant popularity, trips, scenario tags, scheduled send times, and fraud targeting weights.

### Known limitations
- 1,000 customers, 200 merchants, 10 US cities; USD only; no DST.
- No device, IP or login signals, so account takeover is invisible to every detector here by design; no merchant-compromise signals.
- Patterns don't overlap yet (no hybrid attacks).
- Labels are instant by default; a 1–30 day label delay exists in config but is off.
- Legit splurges and amount spikes happen only at home, so big purchases while travelling (a classic false-decline source) are not simulated (#60).
- Scoring is near-real-time (post-authorization, seconds); actions are recorded as `recommended_action`, not enforced inline (#63).
