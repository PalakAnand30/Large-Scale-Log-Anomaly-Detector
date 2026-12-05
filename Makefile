SHELL := /bin/bash
RUN := bash scripts/local_env.sh
COMPOSE := docker compose -f docker/docker-compose.yml -p log-anomaly
N_EVENTS ?= 200000
SEED ?= 42
ANOMALY_PROB ?= 0.002
EVENT_RATE ?= 2

.PHONY: setup lint test data train evaluate up down stream-demo report
setup:
	bash scripts/setup.sh
lint:
	$(RUN) ruff check .
	$(RUN) ruff format --check .
test:
	mkdir -p results
	$(RUN) pytest --junitxml=results/phase_a_tests.xml

data:
	$(RUN) python -m feature_engineering.build_training_data --n-events $(N_EVENTS) --seed $(SEED) --anomaly-prob $(ANOMALY_PROB) --event-rate $(EVENT_RATE)

# Later-phase entry points fail explicitly until implemented/authorized.
train evaluate:
	@echo 'Phase B is pending. Legacy training leaks overlapping windows; see docs/AUDIT.md.' >&2
	@exit 2
up stream-demo:
	@echo 'Phase C is pending. No containers are started by Phase A targets.' >&2
	@exit 2
down:
	$(COMPOSE) down
report:
	$(RUN) python -m scripts.phase_a_report
