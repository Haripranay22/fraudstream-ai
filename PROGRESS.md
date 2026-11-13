# Progress

## Current stage: 1 — generator + Kafka
Stage 0 (setup) ✅

## Decisions
| # | Decision | Why |
|---|----------|-----|
| 1 | Kafka in KRaft mode via Docker | No Zookeeper, simpler, $0 |
| 2 | Labels on separate topic `fraud.labels` | Prevent label leakage into scoring |
| 3 | JSON messages, schema defined in `streaming/schemas.py` | Simple first; Avro/Schema Registry optional later |
| 4 | Local PySpark, not Databricks | $0, same Structured Streaming API |
| 5 | Start Snowflake trial only at Stage 3 | 30-day trial clock |
| 6 | LLM answers only from SQL tool results | No hallucinated numbers |
| 7 | Git repo on `main`; `.env` gitignored, `.env.example` committed | No secrets in history; config keys documented |
| 8 | ROADMAP.md is the task list; PROGRESS.md logs decisions + learning | One source for "what's next", one for "what happened and why" |
| 9 | Repo name `fraudstream-ai` (github.com/Haripranay22/fraudstream-ai) | Short, searchable, signals streaming + AI explainer |
| 10 | `apache/kafka:4.0.0` image, single node as broker + controller | Official image; Kafka 4 is KRaft-only; one node is enough locally |
| 11 | Two listeners: `kafka:29092` (containers), `localhost:9092` (host) | A broker advertises the address clients must use; containers and host reach it differently |
| 12 | Topic auto-create OFF | Topics are made on purpose (1.05); a typo in a topic name fails loudly instead of creating a new topic |
| 13 | Kafka UI = `kafbat/kafka-ui` | Maintained fork; `provectuslabs/kafka-ui` is abandoned |
| 14 | Python client = `confluent-kafka` (not `kafka-python`) | Built on librdkafka: full idempotent producer, faster, used in production. Course may show kafka-python; the API ideas are the same |
| 15 | GNU make on Windows via winget (`ezwinports.make`) | Same `make up/down/logs` works later on Linux/AWS |
| 16 | ~~Coaching mode: I build and run all pipelines/DAGs; Claude hints, reviews, writes tests~~ (replaced by #17) | The goal is to learn Kafka/Spark/Airflow/dbt by hitting and fixing real problems, not to collect generated code |
| 17 | Architect mode: I spec + make design decisions, Claude writes code, I review/run/break it | Modern workflow is spec-driven; interview value is judgment + debugging, not typing boilerplate. BREAK/QUIZ stay hands-on |
| 18 | 3 partitions per topic, partition key `card_id` (Claude-recommended, 1.05) | Fraud rules need order per card, not global order; key gives that. 3 = 3 parallel Spark tasks + a real consumer-group/rebalance demo (1.14–1.16). Throughput alone would justify 1 |
| 19 | `transactions.raw` + `fraud.labels` retention 30 days, equal (Claude-recommended, 1.05) | Source of truth until Snowflake (Stage 3); replay raw into Spark in Stage 2. Equal retention so a label never outlives its transaction (training/eval join needs both) |
| 20 | `transactions.scored` + `alerts` retention 7 days (Claude-recommended, 1.05) | Derived data: rebuild by re-running Spark over raw |
| 21 | `cleanup.policy=delete` everywhere + `retention.bytes` 1 GB per partition (Claude-recommended, 1.05) | `compact` keeps only the latest message per key: on raw (key=card_id) it would erase card history. Byte cap protects laptop disk; whichever limit hits first wins |
| 22 | Every txn carries `event_time`; generator can send some late (1.08) | Arrival time lies: late/batched records look like bursts. Velocity rules must count by event time (Spark watermarks, Stage 2) |
| 23 | Spend baseline per customer per category, mean ± std (option B, 1.08) | One average flags every legit big purchase (a $2k TV for a $40 grocery shopper). Normal depends on what is bought |
| 24 | Spend profiles are generator-only ground truth, kept off the Customer record (1.08) | The detector must learn each customer's normal from the stream; reading the profile = leakage, inflated metrics |
| 25 | Cold start: fall back to the category norm until 5 txns in that category (option a, 1.08) | Standard industry answer; skipping misses fraud, flagging all firsts floods false positives. Threshold in config.yaml |
| 26 | 1–3 cards per customer; txns get `status` approved/declined; card testing in both shapes: per-card test-then-cash-out and per-merchant many-cards (1.08) | Realistic; declines are the key card-testing signal; shape 2 forces a per-merchant aggregation in Stage 2 |
| 27 | Labels per txn + `attack_id` + `attack_seq` (option C, Claude-recommended, 1.09). Card testing shape 2: one `attack_id` for the whole merchant campaign | Mirrors industry: issuers get fraud reports per txn (Visa TC40 / Mastercard SAFE) and models train per txn, while ops work cases. Gives txn-level training + attack-level recall and time-to-detect from one topic |
| 28 | Fraud injected per attack, tuned to ~1.5% of txns; attack split velocity 30 / spike 30 / travel 20 / testing 20 (Claude-recommended, 1.09) | Real card fraud is ~0.1–0.2%: too few examples per pattern at 1k customers. Oversampled but still imbalanced; split by attacks so card testing (10–30 txns each) doesn't swamp the fraud data. State the oversampling in the README |
| 29 | Keep 1,000 customers for Stage 1; consider 10k in Stage 2 (1.09) | Customer count = number of histories, not volume (volume = run time × TPS). Small world is readable in Kafka UI and gets customers past cold start; more customers at the same TPS = sparser histories |
| 30 | Velocity burst: 5–10 txns, 15–90 s apart (event time), different merchant each, mostly online, weighted to digital_goods/electronics/department; amounts upper half of the category's normal range; normal decline rate (Claude-recommended, 1.09) | Stolen card is spent fast before a block, on resellable goods. Normal amounts + normal declines keep it separable from spike and card testing, so per-pattern recall means something |
| 31 | Generator runs a simulated clock: each customer ~2–6 txns per simulated day, simulated time runs faster than wall clock (Claude-recommended, 1.09) | With event_time = wall clock at 50 TPS / 1k customers, every customer transacts every ~20 s and looks like a velocity burst. Simulated clock gives realistic event times and fast data |
| 32 | Impossible travel: normal in-store home txn (legit), then 1–2 fraud in-store txns in a city ≥ 1,000 km away, 10–120 min later; fuel/electronics/department; normal amounts; only far txns labeled. ~2% of legit customers travel (airlines txn, then txns after distance/700 km/h + 2 h) (Claude-recommended, 1.09) | Clone used while the real card is in use at home. Online txns have no cardholder location, so in-store only. Legit travel gives the rule real negatives: speed decides fraud, not 'different city'. Rule needs far apart AND too fast (short hops give fake huge speeds) |
| 33 | `event_time` is ISO-8601 UTC everywhere (1.09) | Mixing local times breaks speed math across time zones (NY→LA gap looks 3 h shorter); flying east would flag legit travelers |
| 34 | Amount spike: 1 txn, 4–12× the customer's category mean, weighted to electronics/department/airlines, mostly online, home location, normal declines. ~1% of legit txns are splurges at 2–5× (Claude-recommended, 1.09) | One big purchase on a stolen card. Legit splurges give real negatives; the 4–5× overlap makes the single-threshold rule imperfect, so XGBoost (Stage 2) has room to improve |
| 35 | Card testing (split 50/50). Shape 1 per card: 2–6 probes $0.50–$5 at donations/digital_goods, 20–120 s apart, 30–70% declined (≥1 approved), then 1–2 cash-out txns at electronics/department (upper-normal amounts) 10–60 min later. Shape 2 per merchant: 10–30 distinct cards × 1 probe at one donations/digital_goods merchant within 5–30 min, 60–90% declined, no cash-out. All probes labeled incl. declined. Legit decline rate 3% (Claude-recommended, 1.09) | Stolen numbers are tested with tiny charges at low-friction merchants; declines are the signature. Shape 2 has 1 txn per card, so per-card rules are blind: needs a per-merchant view (regroup by merchant in Spark, since the key is card_id) |
| 36 | Late events: 2% of all txns (legit and fraud alike) sent late; 80% delayed 30 s–5 min, 20% delayed 30 min–3 h (simulated time); event_time always the true swipe time; send time kept generator-only as `scheduled_send_time` (Claude-recommended, 1.09) | Offline terminals + retries make data arrive out of order. Same rate for fraud avoids 'late = fraud' leakage. Short + long delays let Stage 2 show the watermark trade-off: completeness vs alert speed and memory |
| 37 | Lean customer behavior: preferred categories + merchants, channel tendency, shared daily curve (local time), weekend multiplier, per-customer travel tendency. Skipped: payday/holidays, per-customer decline rates (1.09) | Enough realism that normal depends on the customer, without turning 1.09 into a simulation project |
| 38 | Keep `entities.py`; add `clock.py`, `traffic.py`, `patterns.py` (1.09) | Don't refactor working, tested 1.08 code to match a tidier layout |
| 39 | `label_time = event_time + configurable delay`; `labels.delay_enabled: false` for Stage 1 (delay 1–30 days when on) (1.09) | Schema doesn't assume instant labels; real labels arrive after investigation/chargeback. Switch on later for honest model evaluation |
| 40 | Checklist additions (1.09): legit rapid purchases (mall trips, app sprees) as velocity look-alikes; velocity may reuse a merchant; card-testing cash-out only 60% of the time; spikes sometimes at the customer's usual category/merchant; merchants differ in popularity and fraud targets categories by weight (generator-only); 3-day warm-up with no attacks; anti-shortcut tests | Every pattern gets realistic negatives and variation, so no single field (declined, amount, away, late, online) identifies fraud on its own |
| 41 | Raw txn schema: txn_id, card_id, customer_id, merchant_id, mcc, amount, currency, channel, lat, lon (merchant location; null online), status, event_time. Labels: txn_id, fraud_pattern, attack_id, attack_seq, label_time (1.09) | Nothing in raw says fraud; generator internals (profiles, kind tags, send time, attack ids) never leave the generator |
| 42 | Attack start time is blended: 75% follow the legit daily curve (victim's local time), 25% a flatter curve weighted to night. Result: 15% of attacks start 00–06 local vs 4% of legit txns (1.09) | Real fraud skews to odd hours, but fully uniform timing made hour-of-day a synthetic artifact the model could exploit. Blend keeps it a weak signal (night alone F1 0.08) |
| 43 | Keep `RAW_FIELDS` / `LABEL_FIELDS` in the generator for 1.09; move the canonical schema to `streaming/schemas.py` in 1.11 (#3). Done in #50 | No dependency on a module that doesn't exist yet; the producer is the first consumer of the schema |
| 44 | Project review agents in `.claude/` (8 reviewers + `fraud-engineering-review` skill), committed. Pre-commit review at the end of each BUILD task; full review only at stage-end design reviews | Independent checks for leakage, realism, streaming semantics and tests catch what passing tests miss. Full review = 8 agents re-reading the repo, so keep it for milestones |
| 45 | Producer replays on the simulated clock (`--speed 600` default, ≈30 TPS, 14 days in ~34 min); `--speed max` for fast loads (Claude-recommended, 1.11) | Keeps the event-time vs arrival-time gap real: Stage 2 watermarks and alert latency need it. Fixed TPS would make late events late only in order, not in time |
| 46 | `acks=all` + `enable.idempotence=true` (Claude-recommended, 1.11) | A lost ack + retry would duplicate a txn = fake velocity burst. With RF=1 acks=all equals acks=1; set anyway so the config is right for a 3-broker cluster |
| 47 | Restarts are at-least-once: resend everything with the same deterministic `txn_id`s; Stage 2 dedupes txns on `txn_id` within the watermark, and the label join/eval dedupes labels on `txn_id` too (Claude-recommended, 1.11) | Industry norm (card networks, webhooks, Kafka). A checkpoint file only shrinks duplicates, so Spark needs dedup anyway. Bounded by the watermark so state doesn't grow forever |
| 48 | Labels sent at `max(label_time, own txn's send time)`; `fraud.labels` key = `txn_id` (Claude-recommended, 1.11) | Honors label delay when switched on. A bank can't know fraud before the txn arrives. Labels need no per-card order; txn_id spreads evenly and is the join key |
| 49 | Producer failure handling: Kafka retries up to 5 min (default), then the callback logs + counts the failure and the run continues; exit 1 if any failed/undelivered, 130 on Ctrl+C (flush first); local queue full → wait + retry, never drop; fail fast if Kafka is down or topics are missing (Claude-recommended, 1.11) | One bad message shouldn't stop a 34-min run, but no failure is silent |
| 50 | Topics + `RAW_FIELDS` / `LABEL_FIELDS` / `PATTERNS` moved to `streaming/schemas.py` (does #43, 1.11) | One schema for the producer and (Stage 2) Spark. The producer enforces it: only `RAW_FIELDS` / `LABEL_FIELDS` leave the generator. `streaming/` must never import from `generator/` |
| 51 | `consume_check.py`: group `consume-check`, auto-commit off, commit once after the report, and only if every check passed (a failed or partial run commits nothing). A mid-run rebalance fails the run instead of rewinding. Default reads both topics from the beginning (whole-topic checks); `--resume` reads from committed offsets (counts only). Duplicates dropped on `txn_id` and reported, not failed (Claude-decided, 1.14) | Commit after processing = at-least-once: a crash re-reads, never skips (proved in 1.15 B). Whole-topic checks need everything, so they always rewind. Duplicates are expected after a producer restart (#47) |
| 52 | Checks: exact schema (no label fields in raw), keys (raw=card_id, labels=txn_id), each card on one partition, every label has its txn, fraud rate within ±20% of `target_share`, attack split within ±8 points of `split`. Out-of-order per card is reported only (Claude-decided, 1.14) | Each check maps to a Stage 1 guarantee. Tolerances are ~2.5 sd for 192 attacks; a fixed seed lands at +1.8/+1.4/−0.3/−2.8 points, so a real break shows up |
| 53 | Wait up to 60 s for partition assignment, separate from the 15 s idle timeout (Claude-decided, 1.15) | Found in 1.15 B: a killed consumer keeps its partitions until `session.timeout.ms` (45 s). The first version gave up after 15 s and reported a false failure |
| 54 | Stage 1 finished by Claude on request (2026-11-02): 1.14 spec + build, 1.15 experiments, 1.17 review. Quizzes 1.06/1.16 and the WATCH tasks were not done; the "what we learned" Q&A in the Stage 1 summary replaces them for now | Work got busy; keep momentum instead of stalling. Decisions #51-#53 are Claude's: review and own them before Stage 2 |
| 55 | Legit splurges: long tail 2–8× (truncated Pareto, alpha 1.5) instead of uniform 2–5× (my decision, Option 1, 2026-11-03) | Splurges stopped at a 5× wall, so `amount/category mean > 5` caught 49/57 spikes with 0 false alarms. Real people do spend 6–8× their norm (a laptop, a ring, flights). Now the same rule catches 49 spikes but also 65 legit splurges (precision 0.43): a real trade-off to tune in Stage 2, and room for XGBoost to use context. Same random draws, so every other txn is unchanged |
| 56 | Attack victims picked by card usage: owner's txns/day × the card's 0.6/0.3/0.1 share, for `_victim()` and the per-merchant card-testing sample (my decision, Option A, 2026-11-12) | Uniform picking over cards made fraud rate depend on the card: rank 1/2/3 = 0.97% / 2.43% / 6.14%, owning 1/2/3 cards = 0.71% / 1.66% / 1.97% (customer_id is in raw, so a model could learn both). Real cards get compromised where they're used. After: rank 1.54/1.40/1.35%, cards owned 1.74/1.38/1.43% (overall 1.50%). Test `test_fraud_rate_flat_across_cards` fails above 2× the overall rate |
| 57 | 10,000 customers (was 1,000), same 14 days and 1.5% fraud (my decision, Option A, 2026-11-12). Closes #29 | At 1k a 30% time-split test set holds ~14 spike and ~14 travel attacks: recall ±21 pts at 95%. At 10k: 506 spike / 393 travel / 524 velocity / 338 testing attacks, ±6–7 pts. More customers, not more days, so per-customer history depth is unchanged. Paced replay still ~34 min (~300 TPS); generation 19 s; ~200 MB in Kafka |
| 58 | Plumbing tests (producer, consume check, entities) use a 1k world via `tests/small_world.py`; `test_patterns.py` keeps the real 10k config (Claude-decided, #57) | Full suite on 10k took ~4.5 min (was 21 s). Plumbing tests check mechanics, not fraud statistics; realism and anti-shortcut checks must run on the data we actually ship. Suite now ~1 min |

## Open decisions (from the 1.17 review, yours to make before Stage 2)
1. ~~**Spike vs splurge shortcut**~~ Done, #55. `amount / category mean > 5` catches 49 of 57 spikes with 0 legit hits: legit splurges stop at exactly 5× (`traffic.splurge.mult.max`) and spikes start at 4×, so the overlap is thin. Options: raise splurge max to ~8× with a rare tail, or lower spike min to ~3× with a log-uniform draw. Then add `ratio>5` to the shortcut baseline and `tests/test_patterns.py`.
2. ~~**Card-rank artifact.**~~ Done, #56. Attacks pick a card uniformly; legit traffic uses card weights 0.6/0.3/0.1. The 3rd card gets 17% of attacks but 3.6% of legit txns, so "rarely used card" is a mild synthetic leak. Fix (pick attacked cards by the same weights) or document it.
3. ~~**Thin positives.**~~ Done, #57. 57 spike and 63 travel fraud txns: per-pattern metrics will be noisy. Raise those attack shares or move to 10k customers (#29) before Stage 2 evaluation.
4. Stage 2 notes from the review: an explicit Spark `StructType` in `streaming/` (no type inference); Spark reads `event_time` from the payload, never the Kafka timestamp; a corrupt-record column instead of a dead-letter topic for now; partition count is frozen (see 1.15 C).

## Setup gotchas
- Docker Hub pulls failed with `EOF` when both images downloaded in parallel. Fix: `docker pull apache/kafka:4.0.0` on its own, then `make up`.
- Git Bash rewrites `/opt/...` paths in `docker exec`. Use PowerShell, or prefix `MSYS_NO_PATHCONV=1`.
- `make topics` failed with `Bash/Service/0x80072747`: on Windows, plain `bash` is the WSL launcher (System32\bash.exe), not Git Bash. Fix: Makefile calls Git Bash by full path on Windows.
- Kafka logs a few `ERROR ... DUPLICATE_BROKER_REGISTRATION / timed out` lines at startup — harmless race in combined mode; it registers seconds later.
- On Windows, `.venv\Scripts\python.exe` is a launcher that starts the real Python as a child. Killing the launcher's PID leaves the child running. Use `taskkill /F /T /PID <pid>` (whole tree) to simulate a crash.
- Use the venv: `.venv\Scripts\python -m ...` (system Python has no `faker`). Run tests with `python -m pytest` from the repo root.

## Kafka topics
transactions.raw · fraud.labels · transactions.scored · alerts

## Generator baselines (seed 42)
60.6k txns over 14 simulated days · fraud 1.50% · late 2.0% · 27 legit trips
Shortcut F1 (each field alone as a fraud rule): declined 0.14 · online 0.05 · late 0.02 · away_from_home 0.12 · night 0.08 · amount>300 0.07 · amount>1000 0.11 · amount>2000 0.05
Re-check after any generator change: a big jump means a look-alike broke (`tests/test_patterns.py` fails above 0.5).
After #55 (unchanged above) · spikes, ratio>5: catches 49/57, 65 legit false alarms, precision 0.43 (test fails at precision ≥ 0.7)
After #56 (attack draws shifted, legit txns unchanged): 60,596 txns, fraud 911 (1.50%) · fraud txns: card_testing 474, velocity 315, travel 74, spike 48 · declined 0.23 · online 0.05 · late 0.02 · away 0.13 · night 0.10 · amount>300 0.05 · >1000 0.07 · >2000 0.05 · ratio>5: 44/48 spikes, 65 legit, precision 0.40. `declined` rose 0.14 → 0.23 because card testing happens to be 52% of fraud txns at seed 42 (36% before). It tracks that share across seeds (old code, seed 3: 57% share, F1 0.24), so it's seed noise from big per-merchant attacks, not the fix
**Current, after #57 (10k customers):** 618,681 txns · fraud 9,300 (1.50%) · late 2.01% · 275 legit trips · fraud txns: card_testing 4,188, velocity 4,003, travel 603, spike 506 · shortcut F1: declined 0.19 · online 0.05 · late 0.02 · away 0.11 · night 0.08 · amount>300 0.06 · >1000 0.09 · >2000 0.05 · ratio>5: 435/506 spikes, 856 legit, precision 0.34 · fraud rate by card rank 1.52/1.45/1.45%, by cards owned 1.52/1.50/1.50%

## Stage 2 cautions (from the 1.11 reviews)
- A label can be *read* before its txn: separate topics/partitions have no ordering between them. The label join must handle a `txn_id` it hasn't seen yet.
- Kafka record timestamp = arrival time (wall clock); `event_time` in the payload = swipe time. Per card, partition order is arrival order, not event-time order.
- Train/eval only on labels with `label_time` ≤ the cutoff, and switch `labels.delay_enabled` on before training (label maturity). `fraud.labels` is for training/eval only, never read by the scoring stream.
- Feature tables must never contain `fraud_pattern`, `attack_id`, `attack_seq`, `label_time` (add a test). Windows are trailing only, on event_time.

## Metrics to report
Precision, recall, F1, dollar-weighted recall, FPR, p50/p95 alert latency — per fraud pattern, rules vs XGBoost

## Watch log
<!-- 3 lines per WATCH task: ### <task #> — <lecture>, then key idea / how it applies here / open question -->

## Break log
<!-- 1.15 etc.: what I broke, what happened, what I learned -->
### 1.11 (unplanned): laptop slept mid-run
- **What broke:** laptop went to sleep during a 34-min paced run. Result: `queued 61,499 | failed 15,256`, all `_MSG_TIMED_OUT` ("Local"), exit 1. Broker stayed healthy (no restart, no errors in logs).
- **What happened:** sleep froze the producer and Docker's VM; on wake the host→container link (localhost:9092) was down for minutes. The producer kept queuing, librdkafka kept retrying, and everything not acked within `delivery.timeout.ms` (5 min) failed. ~8–9 min of traffic lost.
- **What I learned:** "Local" errors = the client gave up, not the broker. A healthy broker can still be unreachable. Failures were loud and counted (#49), but lost messages are only recovered by re-running, which duplicates what already landed (#47): a later check showed 108k raw msgs for a 60.6k run until `make clean`. Same failure in prod = network partition / broker failover.

### 1.15 A: broker stopped mid-produce (run by Claude, 2026-11-02)
- **What broke:** `docker stop kafka` 20 s into a `--speed 20000` run; `docker start` 31 s later.
- **What happened:** delivered froze at 15,508 while queued kept growing to 60k (the producer buffers locally). librdkafka logged `Disconnected` / `Connect ... failed` and retried. After the restart: all 61,499 delivered, failed 0, exit 0. `consume_check`: 60,589 unique txns, **0 duplicates**, all checks pass.
- **What I learned:** an outage shorter than `delivery.timeout.ms` (5 min) is invisible in the data: retries + idempotence give exactly one copy per message within one run. Compare the laptop-sleep break, where the outage was longer than 5 min and messages failed. The difference is outage length vs the delivery timeout.

### 1.15 B: consumer crashed before commit (run by Claude, 2026-11-02)
- **What broke:** queued a 246k-message backlog (4 producer re-runs), started `consume_check --resume`, force-killed it 3 s in (mid-read).
- **What happened:** the group's committed offsets didn't move (lag stayed 245,996). The next `--resume` waited 42 s, then re-read the whole backlog, including the part the dead run had already read, and committed: lag 0. The first try reported a false failure: it gave up after its 15 s idle timeout while the dead member still held the partitions (fixed, #53).
- **What I learned:** commit after processing = at-least-once: a crash costs a re-read, never a skip. A crashed member isn't removed until `session.timeout.ms` (45 s) passes, so the group pauses that long. A clean `close()` leaves at once. Also: reading 61k msgs took 1.7 s, so the first kill attempts came too late (and on Windows, killing the venv launcher doesn't kill Python).

### 1.15 C: added a partition (run by Claude, 2026-11-02, scratch topic `break.partitions`)
- **What broke:** 200 card keys on a 3-partition topic, then `--alter --partitions 4`, then the same keys again.
- **What happened:** **152 of 200 cards (76%)** now land on a different partition. Scratch topic deleted afterwards; `transactions.raw` untouched.
- **What I learned:** partition = `hash(key) % partition count`, so changing the count reshuffles almost every key, not just 1/4. Old events for a card stay on the old partition and new ones go to the new one, so per-card order across the change is gone. That's why partitions are chosen up front (#18). To grow later: a new topic + migration, not `--alter`.

## Next
Stage 1 done (tag `stage-1`). Verified 2026-11-02 on a clean Kafka: 60,589 raw (20,613 / 18,734 / 21,242 per partition) + 910 labels, `make check` all PASS, 99 tests pass.
Stage 2 started 2026-11-03, work mode B (Claude builds Spark plumbing; I decide fraud logic). Open decision 1 done (#55). Open decisions 2 (#56) and 3 (#57) done. Verified 2026-11-12 on a clean Kafka with 10k customers: 618,681 raw (214,931 / 204,008 / 199,742 per partition) + 9,300 labels, produced at max speed in 34 s, 0 failed, 0 duplicates, `make check` all 7 PASS (attack split within 2.3 pts). Next: install Java 17, then dedupe on `txn_id` + rules spec, install Java 17, then dedupe on `txn_id` + rules spec.
