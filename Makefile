# .env (gitignored) -> environment for every target, so dbt and the loader see SNOWFLAKE_*
-include .env
export

.PHONY: up down logs ps clean topics produce check test spark spark-test check-scored load dbt-build airflow-up airflow-down airflow-run explain app app-demo api api-demo model-scores

# On Windows, plain `bash` resolves to the WSL launcher (System32\bash.exe); use Git Bash instead
ifeq ($(OS),Windows_NT)
BASH_EXE := "C:/Program Files/Git/bin/bash.exe"
PY := .venv/Scripts/python
else
BASH_EXE := bash
PY := .venv/bin/python
endif

up:        ## start Kafka + Kafka UI (http://localhost:8080)
	docker compose up -d --wait

down:      ## stop containers, keep data
	docker compose down

logs:      ## follow Kafka logs
	docker compose logs -f kafka

ps:        ## container status
	docker compose ps

clean:     ## stop and DELETE all Kafka data (+ Spark's Ivy cache)
	docker compose --profile spark down -v

topics:    ## create the 4 pipeline topics (safe to re-run)
	$(BASH_EXE) scripts/create_topics.sh

produce:   ## replay the generated dataset into Kafka as fast as possible
	$(PY) -m generator.producer --speed max

check:     ## read both topics back and check them (1.14)
	$(PY) -m tests.consume_check

check-scored: ## read transactions.scored + alerts back and check them (2.06)
	$(PY) -m tests.scored_check

test:      ## unit tests (no Kafka needed)
	$(PY) -m pytest -q

JOB ?= streaming/smoke.py
spark:     ## run a Spark job in Docker, e.g. make spark JOB=streaming/smoke.py (Spark UI: localhost:4040)
	docker compose run --rm --build --service-ports spark $(JOB) $(ARGS)

spark-test: ## Spark unit tests, inside the Spark container (no Kafka needed)
	docker compose run --rm --build --no-deps --entrypoint python3 spark -m pytest -q tests/spark

load:      ## Stage 3: push new Kafka messages to Snowflake RAW (needs SNOWFLAKE_* in .env)
	$(PY) -m loader.kafka_to_snowflake

dbt-build: ## Stage 3: run + test the dbt models locally (or run them inside Snowflake Workspaces)
	$(PY) -m dbt.cli.main build --no-partial-parse --project-dir dbt --profiles-dir dbt

airflow-up:   ## Stage 4: start Airflow (UI http://localhost:8081, no login locally)
	docker compose --profile airflow up -d --build airflow

airflow-down: ## Stage 4: stop Airflow (keeps its history)
	docker compose --profile airflow stop airflow

airflow-run:  ## Stage 4: run the daily pipeline once now
	docker compose exec airflow airflow dags unpause fraudstream_daily
	docker compose exec airflow airflow dags trigger fraudstream_daily

explain:      ## Stage 5: explain one alert, e.g. make explain ALERT=txn:<txn_id>
	$(PY) -m explainer.explain $(ALERT)

app:          ## Stage 5: fraud alert desk (alerts + why + AI explanation) at http://localhost:8501
	$(PY) -m streamlit run explainer/app.py

app-demo: export FRAUDSTREAM_DEMO=1   # target-specific: works in cmd.exe and bash
app-demo:     ## Stage 5: same page on built-in sample alerts (no Snowflake/OpenAI needed)
	$(PY) -m streamlit run explainer/app.py

api:          ## Stage 5: the same explainer over HTTP, docs at http://localhost:8000/docs
	$(PY) -m uvicorn api.main:app --port 8000

api-demo: export FRAUDSTREAM_DEMO=1
api-demo:     ## Stage 5: the API on built-in sample alerts (no Snowflake/OpenAI needed)
	$(PY) -m uvicorn api.main:app --port 8000

model-scores: ## shadow-score every txn in Snowflake with the trained model (after make spark JOB=ml/train.py)
	docker compose --profile airflow run --rm --no-deps --entrypoint python3 airflow -m ml.score_batch
