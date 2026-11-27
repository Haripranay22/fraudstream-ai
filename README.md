# fraudstream-ai

Real-time card fraud detection: Kafka → Spark Structured Streaming → Snowflake/dbt → Airflow, with an LLM analyst that explains alerts using only SQL-verified numbers.

Status: Stage 1 (generator + Kafka) done; Stage 2 (Spark scoring) next. See [ROADMAP.md](ROADMAP.md) and [PROGRESS.md](PROGRESS.md).

## Stage 1: generator + Kafka

```
generator (simulated clock)          Kafka (KRaft, 1 broker, 3 partitions per topic)
  customers, cards, merchants   ──►  transactions.raw   key = card_id   (no labels, ever)
  legit traffic + 4 attacks     ──►  fraud.labels       key = txn_id    (training/eval only)
                                     transactions.scored, alerts        (Stage 2)
                                          │
                     tests/consume_check.py: reads both back, joins on txn_id, checks
```

**Run it**
```bash
make up && make topics      # Kafka + Kafka UI (localhost:8080), 4 topics
make produce                # 185,571 txns + 2,787 labels, 42 simulated days (or: python -m generator.producer, paced ~101 min)
make check                  # counts, fraud rate per pattern, 7 checks; exit 0 = all pass
make test                   # 149 host tests, no Kafka or Spark needed
make spark                  # Stage 2: Spark 4.0 in Docker reads transactions.raw (smoke job; Spark UI localhost:4040)
make spark JOB=streaming/ingest.py   # parse + validate + dedupe -> data/ingest/, bad rows -> data/quarantine/
make spark JOB=streaming/profiles.py # nightly customer/category spend profiles -> data/profiles/
make spark JOB=streaming/score_stream.py # rules -> transactions.scored (every txn) + alerts
make check-scored           # read scored + alerts back, 10 contract checks
make spark-test             # 44 Spark tests in the container
```
Stage 2 run order: `ingest.py` → `profiles.py` (needs `data/ingest/`) → `score_stream.py` → `make check-scored`.

**Delivery guarantees.** The producer uses `acks=all` and idempotence, so retries inside one run never duplicate a message. With one broker (replication factor 1), `acks=all` adds no durability locally; the setting is there for a real cluster. A producer restart resends everything with the same `txn_id`s, so delivery is at-least-once. Downstream dedupes on `txn_id` (the check does; Stage 2 will). The consumer commits only after a passing report, so a crash means a re-read, never a skip. Nothing here is exactly-once.

**Verified** (seed 42, 42-day config, clean topics, 2026-11-27): 185,571 raw + 2,787 labels, 1.50% fraud, all 7 checks pass. Spark smoke job read all 185,571 in 10 micro-batches. (Stage 1, 14-day config: 60,589 raw + 910 labels.)

**Failure behavior** (break experiments, [PROGRESS.md](PROGRESS.md) → Break log):
- (14-day runs) Broker down 31 s mid-produce: deliveries paused, then all 61,499 landed; 0 lost, 0 duplicates.
- Laptop asleep > 5 min mid-produce: 15,256 messages timed out (counted, exit 1); re-running duplicated what had landed (108k raw for a 60.6k run), which the check dedupes.
- Consumer killed before commit: offsets didn't move; the next run waited 42 s for the dead member's session to expire, then re-read everything.
- 3 → 4 partitions: 76% of keys moved partition, so per-card order breaks. Partition counts are fixed up front.

**Not done (on purpose):** single broker, JSON without a schema registry, no consumer-lag monitoring, no dead-letter topic.

## Synthetic data

All data is synthetic, made by `generator/` (run `python -m generator.patterns` for a sample). Same seed + same `generator/config.yaml` = same dataset.

**Fraud prevalence is intentionally elevated.** About 1.5% of transactions are fraud, versus roughly 0.1–0.2% in real card portfolios. That gives each pattern enough examples to train and evaluate on. Results here should not be read as real-world rates, and the model will also be tested at lower prevalence.

### Fraud patterns
| Pattern | What happens |
|---|---|
| `velocity_burst` | A stolen card makes 5–10 normal-sized purchases seconds apart, mostly online |
| `impossible_travel` | A cloned card is used in a store ≥ 1,000 km from where the real card was just used |
| `amount_spike` | One purchase at 4–12× what the customer normally spends in that category |
| `card_testing` | Tiny probes with heavy declines: several on one card (sometimes followed by a cash-out), or many cards at one merchant |

Legit traffic includes look-alikes for each pattern: rapid purchase sprees, real trips, 2–5× splurges, 3% declines. 2% of all transactions arrive late, fraud and legit alike. No single field identifies fraud on its own; `tests/test_patterns.py` checks this.

### What gets published
- **`transactions.raw`**: `txn_id, card_id, customer_id, merchant_id, mcc, amount, currency, channel, lat, lon, status, event_time`. `lat`/`lon` are the merchant's location (null online). Times are ISO-8601 UTC.
- **`fraud.labels`**: `txn_id, fraud_pattern, attack_id, attack_seq, label_time`. One label per fraudulent transaction; `attack_id` groups the transactions of one attack.

**Hidden generator metadata** never leaves the generator: spend profiles, behavior profiles, merchant popularity, trips, scenario tags, scheduled send times, and fraud targeting weights.

### Known limitations
- 1,000 customers, 200 merchants, 10 US cities; USD only; no DST.
- No device, IP, account-takeover, recurring-payment, or merchant-compromise signals.
- Patterns don't overlap yet (no hybrid attacks).
- Labels are instant by default; a 1–30 day label delay exists in config but is off.
- Legit splurges and amount spikes happen only at home, so big purchases while travelling (a classic false-decline source) are not simulated (#60).
- Scoring is near-real-time (post-authorization, seconds); actions are recorded as `recommended_action`, not enforced inline (#63).
