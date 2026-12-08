.PHONY: up down logs ps clean topics produce check test spark-build spark-smoke spark-dedupe spark-score spark-test rules-eval train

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

clean:     ## stop and DELETE all Kafka data
	docker compose down -v

topics:    ## create the 4 pipeline topics (safe to re-run)
	$(BASH_EXE) scripts/create_topics.sh

produce:   ## replay the generated dataset into Kafka as fast as possible
	$(PY) -m generator.producer --speed max

check:     ## read both topics back and check them (1.14)
	$(PY) -m tests.consume_check

test:      ## unit tests (no Kafka needed)
	$(PY) -m pytest -q

# ---- Stage 2: Spark runs in Docker (#59) ------------------------------------
SPARK := docker compose run --rm spark

spark-build: ## build the Spark image (once, and after docker/ changes)
	docker compose build spark

spark-smoke: ## Spark reads both topics as a batch and checks them
	$(SPARK) spark-submit streaming/smoke_read.py

spark-dedupe: ## dedupe stream over transactions.raw, resumes from its checkpoint (ARGS=--reset to start over)
	$(SPARK) spark-submit streaming/dedupe_check.py $(ARGS)

spark-score: ## score transactions.raw -> transactions.scored + alerts (ARGS=--once, --reset)
	$(SPARK) spark-submit streaming/score_stream.py $(ARGS)

train:       ## XGBoost on the #76 features vs the rules (ARGS=--rebuild to recompute tables)
	$(PY) -m ml.train $(ARGS)

rules-eval:  ## rules vs labels, plain Python (ARGS=--scored also compares with the stream's output)
	$(PY) -m tests.rules_eval $(ARGS)

spark-test:  ## Spark unit tests, inside the container
	$(SPARK) python3 -m pytest -q -p no:cacheprovider tests/spark
