# fraudstream-ai

Real-time card fraud detection: Kafka → Spark Structured Streaming → Snowflake/dbt → Airflow, with an LLM analyst that explains alerts using only SQL-verified numbers.

Status: Stage 1 (generator + Kafka) done; Stage 2 (Spark scoring) in progress: rule scoring streams `transactions.raw` → `transactions.scored` + `alerts`; XGBoost next. See [ROADMAP.md](ROADMAP.md) and [PROGRESS.md](PROGRESS.md).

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
make produce                # 618,681 txns + 9,300 labels (or: python -m generator.producer, paced ~34 min at ~300 TPS)
make check                  # counts, fraud rate per pattern, 7 checks; exit 0 = all pass
make test                   # 201 unit tests (~1 min), no Kafka needed
```

**Spark (Stage 2)** runs in Docker (no native Spark on Windows):
```bash
make spark-build            # once: Spark 4.2.1 image + Kafka connector config
make spark-smoke            # Spark reads both topics as a batch: 7 checks
make spark-dedupe           # dedupe stream on txn_id (3 h watermark); ARGS=--reset to start over
make spark-score            # rule scoring stream -> transactions.scored + alerts; ARGS="--once --reset" = whole topic, fresh
make rules-eval             # rules vs labels in plain Python; ARGS=--scored also checks the stream's output (parity)
make spark-test             # 66 Spark tests, inside the container
make train                  # features -> XGBoost -> rules vs rules + model (~4 min first run, then cached)
```

## Stage 2: rule scoring

```
transactions.raw ─► parse ─► dedupe (txn_id, 3 h watermark)
   ─► per customer: velocity, travel, amount spike, card testing per card, cash-out
   ─► per merchant: card testing across cards          (one query, one checkpoint)
   ─► transactions.scored (every txn: reason_codes, severity)   alerts (txns with a code)
```

| Reason code | Fires when | Severity |
|---|---|---|
| `VELOCITY_BURST` | ≥ 5 txns on the card in the trailing 5 min | high |
| `IMPOSSIBLE_TRAVEL` | in-store, ≥ 500 km from the last trusted location at ≥ 900 km/h | high |
| `AMOUNT_SPIKE` | ≥ $100 and ≥ 5× the customer's usual spend in the category | medium (step-up) |
| `CARD_TESTING_CARD` | ≥ 2 txns ≤ $5 on the card in 10 min, ≥ 1 declined | high |
| `CARD_TESTING_MERCHANT` | ≥ 5 cards with a declined txn ≤ $5 at the merchant in 10 min | high |
| `CARD_TESTING_CASHOUT` | a txn > $5 within 60 min after card testing on that card | high |

Rule logic is pure Python (`streaming/rules.py`); `streaming/score_stream.py` only moves rows and state (Spark `transformWithStateInPandas`). Thresholds and the reasons for them: PROGRESS.md #68-#73.

**Results** (in-sample: thresholds were picked on seed 42; seeds 7 and 3 are held-out worlds of the same generator):

| | seed 42 | seed 7 | seed 3 |
|---|---|---|---|
| alerts precision / recall | 0.85 / 0.59 | 0.85 / 0.60 | 0.85 / 0.58 |
| high severity precision | 0.95 | 0.95 | 0.95 |
| medium (amount spike) precision | 0.35 | 0.35 | 0.36 |
| false-positive rate (legit txns alerted) | 0.16% | 0.16% | 0.16% |

Recall per pattern (seed 42): travel 0.90, amount spike 0.75, card testing 0.65, velocity 0.46 (the first 4 txns of every burst get through by design). The rules are the baseline the XGBoost model has to beat. Same generator for all seeds, so these numbers say the rules are stable, not that they'd hold on real data.

## Stage 2: model (XGBoost + rules)

`make train` replays raw txns (only what Kafka holds) through `streaming/features.py` and the rules, joins labels last, and trains XGBoost on 20 trailing-window features plus the 6 rule codes (#76, #79). Split by time (#74): train days 4-10, thresholds fitted on days 11-12, test on days 13-14 and on a second world (seed 7) of unseen customers. Alerts come in two tiers (#77): high (block/review) and medium (step-up), with the amount-spike rule kept as a step-up guardrail, because spikes look like legit splurges to any model.

| seed 7 (unseen customers) | alerted | precision (high / medium) | recall | $ recall | velocity | travel | spike | testing |
|---|---|---|---|---|---|---|---|---|
| rules alone | 1.27% | 0.87 (0.96 / 0.38) | 0.60 | 0.67 | 0.45 | 0.88 | 0.76 | 0.67 |
| rules + model | 1.84% | 0.86 (0.91 / 0.28) | 0.86 | 0.88 | 0.78 | 0.91 | 0.78 | 0.94 |
| model, top N at the rules' volume | 1.27% | 0.99 | 0.69 | 0.38 | 0.58 | 0.83 | 0.00 | 0.84 |

**Labels are known instantly here** (#75): with real 1-30 day delays only 15% would be known at training time; measured next. Seed 7 is a different simulated population, but it was also used to choose the alert policy (#79), so it is not a pristine test.

How to read it: rules + model alerts more (1.84% vs 1.27%), so part of the recall gain is volume. At the rules' own volume, the model alone is far more precise (0.99 vs 0.87) with higher recall (0.69 vs 0.60), but it misses every amount spike, so its dollar recall falls (0.38); that is why the spike rule stays as a guardrail. The high tier is a little less precise than the rules' high (0.91 vs 0.96), and the medium tier is 0.28, a step-up rather than a block. Test days 13-14 (seed 42): rules 0.83 precision / 0.61 recall at 0.95% alerted; rules + model 0.84 / 0.87 at 1.34%.

**Caveats:** one generator for all data, and card-testing campaigns are unrealistically clean: the top feature (distinct cards with small declines at a merchant) carries 22% of the gain, and the rule codes together about 44%, so part of what the model learned is the rules themselves. The model scores **after authorisation** (it uses the txn's own approve/decline status); a pre-auth model would lose those signals.

**Delivery guarantees.** The producer uses `acks=all` and idempotence, so retries inside one run never duplicate a message. With one broker (replication factor 1), `acks=all` adds no durability locally; the setting is there for a real cluster. A producer restart resends everything with the same `txn_id`s, so delivery is at-least-once. Downstream dedupes on `txn_id`: the check does, and Spark does in a stream (`streaming/dedupe.py`, 3 h event-time watermark). The consumer commits only after a passing report, so a crash means a re-read, never a skip. Nothing here is exactly-once.

**Verified** (Stage 1 world of 1,000 customers, seed 42, clean topics): 60,589 raw (20,613 / 18,734 / 21,242 per partition) + 910 labels, 1.50% fraud, every label joins its txn, every card stays on one partition.

**Failure behavior** (break experiments, [PROGRESS.md](PROGRESS.md) → Break log):
- Broker down 31 s mid-produce: deliveries paused, then all 61,499 landed; 0 lost, 0 duplicates.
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

Legit traffic includes look-alikes for each pattern: rapid purchase sprees, real trips, 2–8× splurges, 3% declines. 2% of all transactions arrive late, fraud and legit alike. No single field identifies fraud on its own; `tests/test_patterns.py` checks this.

### What gets published
- **`transactions.raw`**: `txn_id, card_id, customer_id, merchant_id, mcc, amount, currency, channel, lat, lon, status, event_time`. `lat`/`lon` are the merchant's location (null online). Times are ISO-8601 UTC.
- **`fraud.labels`**: `txn_id, fraud_pattern, attack_id, attack_seq, label_time`. One label per fraudulent transaction; `attack_id` groups the transactions of one attack.

**Hidden generator metadata** never leaves the generator: spend profiles, behavior profiles, merchant popularity, trips, scenario tags, scheduled send times, and fraud targeting weights.

### Known limitations
- 10,000 customers, 200 merchants, 10 US cities; USD only; no DST.
- No device, IP, account-takeover, recurring-payment, or merchant-compromise signals.
- Patterns don't overlap yet (no hybrid attacks).
- Labels are instant by default; a 1–30 day label delay exists in config but is off.
