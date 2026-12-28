# Roadmap

Modes: SPEC (I decide + write the spec) · BUILD (Claude codes from my spec, I review + run) · BREAK · QUIZ · WATCH (optional, only what a decision needs)
Default flow per component: SPEC → BUILD → run → BREAK/QUIZ. See CLAUDE.md → Architect mode.
Course: "Apache Kafka for Data Engineering" (DataVidhya). WATCH is optional: watch a lecture when a SPEC decision needs it; log 3 lines in PROGRESS.md.

## Stage 0 — Setup ✅
- [x] 0.01 Problem framing, repo structure, CLAUDE.md, PROGRESS.md
- [x] 0.02 git init, .gitignore, .env.example, README stub

## Stage 1 — Generator + Kafka ✅
Unticked WATCH tasks were skipped (optional, decision #54).
- [ ] 1.01 WATCH — Sec 1 "Real-time Analytics Stack"; Sec 2 "Apache Kafka Masterclass", "Why Do We Need Kafka?"
- [ ] 1.02 WATCH — Sec 3 Docker (first 2 lectures, skip if familiar); Sec 4 "Kafka Installation Guide Docker"
- [x] 1.03 BUILD-CLAUDE — `docker-compose.yml` (Kafka KRaft + Kafka UI), `Makefile` (up/down/logs), `requirements.txt`. Done: `make up` works, Kafka UI shows the cluster at localhost:8080 (built by Claude before coaching mode)
- [x] 1.03b QUIZ — Own the infra: `make clean` → `make up` yourself; answer 5 design questions on docker-compose.yml (listeners, KRaft roles, CLUSTER_ID + volume, auto-create off, RF=1). Done: answered without notes
- [ ] 1.04 WATCH — Sec 5 "Kafka CLI Tools Basics", "Explore How Kafka Works (Internals)"
- [x] 1.05 SPEC → BUILD — I decide partitions, retention, cleanup policy per topic; Claude writes `scripts/create_topics.sh`; I run it + produce/consume a test message by hand. Done: topics visible in UI, choices logged
- [ ] 1.06 QUIZ (optional: questions in the Stage 1 summary) — topics, partitions, offsets, brokers (3 questions)
- [ ] 1.07 WATCH — Sec 5 "Python - Producer and Consumer"
- [x] 1.08 SPEC → BUILD — I spec the entity model + config knobs; Claude writes `generator/config.yaml` + `generator/entities.py` (customers w/ home geo, cards, merchants w/ MCC + geo). Done: script prints sample entities
- [x] 1.09 SPEC → BUILD — `generator/patterns.py`: I define the 4 fraud patterns (a 5th, account_takeover, came in #116) (thresholds, timing, mix); Claude implements the injectors + `tests/test_patterns.py` from my spec. Done: tests pass, each pattern is generated and labeled
  - Carry-over from 1.08: `status` + declines (normal low rate, high during card testing); card testing both shapes; some events sent late (event_time ≠ send time)
  - Realism adds: legit look-alikes (real travel, real big purchase, transit tap bursts); fraud rate ~0.1–0.5%; label delay on `fraud.labels` (chargebacks arrive days later)
- [ ] 1.10 WATCH — Sec 5 "Kafka Producers In-Depth" Part 1 + Part 2
- [x] 1.11 SPEC → BUILD — I decide key, acks, idempotence, error handling; Claude writes `generator/producer.py`: key=card_id, acks=all, idempotence, callbacks; transactions → `transactions.raw`, labels → `fraud.labels`; configurable TPS. Done: messages flowing in UI, no labels in raw
- [ ] 1.12 WATCH — Sec 6 Broker, Topics & Partitions (all 3). Log the partition-key decision in PROGRESS.md
- [ ] 1.13 WATCH — Sec 5 Consumers Part 1–3
- [x] 1.14 SPEC → BUILD — I decide commit strategy + checks; Claude writes `tests/consume_check.py`: consumer group, manual commit, reports counts + fraud rate per pattern by joining raw + labels on txn_id. Done: rates match config within tolerance (built by Claude 2026-11-02, decisions #51-#53; all 7 checks pass live)
- [x] 1.15 BREAK — kill broker mid-produce; crash consumer before commit; add a partition. Log observations (run by Claude 2026-11-02; your own re-run optional, see Break log)
- [ ] 1.16 QUIZ (optional: questions in the Stage 1 summary) — producer delivery guarantees, consumer commits, rebalancing, key ordering (5 questions)
- [x] 1.17 Design review — I explain the Stage 1 architecture, Claude probes; update README section; `git tag stage-1` (8-agent review by Claude 2026-11-02; your verbal walk-through still pending)

## Stage 1.5 — Avro + Schema Registry
- [ ] 1.5 (expand when started) — WATCH Sec 8 → add Schema Registry to compose → migrate producer/consumer JSON → Avro

## Stage 2 — Spark scoring ✅
Open Stage 1 review items settled (#55-#63). Operating spec (action tiers, budget, costs) = #62; near-real-time framing = #63.
- [x] 2.01 SPEC → BUILD — Spark runtime (Docker, #64) + `make spark` + `streaming/smoke.py` (reads `transactions.raw` to the console). Done: all 185,571 rows read in 10 micro-batches
- [ ] 2.02 WATCH (optional) — Sec 10 "Window Function"; Stock project: Spark batch + real-time lectures
- [x] 2.03 SPEC → BUILD — `streaming/ingest.py`: explicit `StructType`, JSON parse, corrupt-record column, `event_time` from the payload, watermark, dedupe on `txn_id` (#47, #58). Done: 185,571 rows = 185,571 unique txn_id; 32 Spark tests (`make spark-test`). Double-produce proof moves to 2.04
- [x] 2.04 BREAK — produce twice; an event later than the watermark; a malformed message. Log observations (run by Claude 2026-11-27 on request; your own re-run optional, see Break log)
- [x] 2.05 SPEC → BUILD — `streaming/rules.py`: my 4 rules (threshold, reason code, action tier per #62) + tests. Done: rules_core (32 host tests) + rules/profiles (40 Spark tests incl. ingest); sanity run on 42 days (#74-#82)
- [x] 2.06 SPEC → BUILD — `score_stream.py` → `transactions.scored` + `alerts`: output schema, checkpoint, sink guarantees. Done: 185,571 scored + 1,760 alerts (20k-message batches; 1,753 with 2k batches, see 2.07), `make check-scored` 10/10 PASS (#83-#87)
- [x] 2.07 BREAK — kill Spark mid-stream, restart from the checkpoint, check output duplicates (run by Claude 2026-11-27; see Break log)
- [x] 2.08 SPEC → BUILD — rules evaluation vs `fraud.labels` with the #62 metric. Done: `reports/rules_v1.md` (TEST days: $ recall 0.65, cost −51% vs no rules, #122) + 27-setting sweep (#88-#89)
- [x] 2.09 SPEC → BUILD — `ml/`: point-in-time features, time-based split, XGBoost. Done: `ml/train.py`, VALID AP 0.84 (#90-#93)
- [x] 2.10 SPEC → BUILD — rules vs XGBoost evaluation; model scoring in the stream. Done: `reports/rules_vs_model.md`, shadow `model_score` in `transactions.scored`, skew 0 (#94-#95)
- [x] 2.11 SPEC → BUILD — latency. Done: Kafka in → start of the scoring micro-batch p50 5.4 s, p95 8.3 s (#96)
- [x] 2.12 QUIZ + design review — I walk through Stage 2; `git tag stage-2` (8-agent review + fixes by Claude 2026-11-28, #97; your walk-through still pending: questions in PROGRESS → Stage 2 design review)

## Stage 3 — Snowflake + dbt
Snowflake-native (#98): dbt runs inside Snowflake (Workspaces / dbt Projects); a loader pushes Kafka → Snowflake.
- [x] 3.01 SPEC → BUILD — `snowflake/setup.sql` (resource monitor, XS warehouse, FRAUDSTREAM db, project role + user). Done when: it runs in Snowsight and the loader connects. Done 2026-12-13 (two fixes: quoted username grant, comment-safe SQL split)
- [x] 3.02 SPEC → BUILD — `loader/kafka_to_snowflake.py` → RAW.KAFKA_* (JSON VARIANT + Kafka coordinates). Done when: RAW row counts = Kafka. Done: 185,571 / 2,787 / 185,571 / 1,760, all equal to Kafka
- [ ] 3.03 BREAK — load twice; kill a load mid-way; let a topic's retention expire before loading
- [x] 3.04 SPEC → BUILD — `dbt/`: staging (typed, first copy wins) → MARTS (facts, dims, reconciliation) + EVAL (labels, KPIs vs #62) + leakage test. Done when: `dbt build` passes in Snowflake. Done: `make dbt-build` PASS=47 (13 models, 34 tests) in 14 s
- [x] 3.05 SPEC → BUILD — batch backfill: score the txns Spark never scored (#72): built in Stage 4 (#104)
- [x] 3.06 SPEC → BUILD — metric marts / whitelisted queries for the Stage 5 explainer (built as 5.01, #108)
- [ ] 3.07 QUIZ + design review; `git tag stage-3`

## Stage 4 — Airflow ✅
- [x] 4.01 BUILD — orchestrator image (Spark + Airflow 3.3.2 + dbt + clients), compose service, `make airflow-up/-run/-down` (#103)
- [x] 4.02 BUILD — `batch/backfill.py` (= 3.05): score what the stream missed + repair missing alerts (#104)
- [x] 4.03 BUILD — DAG `fraudstream_daily`: ingest → profiles → score → backfill → load_snowflake → dbt_build (#105). Tested end-to-end here up to the Snowflake step (no credentials in the sandbox)
- [x] 4.04 RUN (you) — `make airflow-up`, `make airflow-run` on your laptop: all 6 tasks green incl. Snowflake (2026-12-13, 1 min 39 s; needed #106 Postgres)
- [x] 4.05 BREAK — fail a task: happened for real (Kafka lost its topics), retry + failure + recovery logged (#107)

## Stage 5 — AI explainer
- [x] 5.01 BUILD — whitelisted queries (`explainer/queries.py`) (#108)
- [x] 5.02 BUILD — number check (`explainer/grounding.py`) (#109)
- [x] 5.03 BUILD — OpenAI tool-calling explainer, `make explain ALERT=...` (#110)
- [x] 5.04 BUILD — analyst page (Streamlit), `make app` (#111). 8 tests with a fake OpenAI client
- [~] 5.05 RUN (you) — partly: live runs during the owner's test reports (#112, #115) found and fixed wrong answers; the formal 3-alert number check is still to do — — add OPENAI_API_KEY, explain 3 alerts (travel, velocity, card testing), check every number against Snowflake
- [~] 5.06 BREAK — partly: the retest (#115) asked about a non-rule ("Card recently tested") and the fix makes it answer "not available" — — ask it something the whitelist can't answer; confirm it says "not available" instead of guessing

## Stage 6 — AWS + docs
AWS deployment scoped out by the owner (#127): the project runs locally in Docker. Docs done: README with architecture diagram and final metrics.
