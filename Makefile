SHELL := /bin/bash
RUN := bash scripts/local_env.sh
COMPOSE := docker compose -f docker/docker-compose.yml -p log-anomaly
N_EVENTS ?= 200000
SEED ?= 42
ANOMALY_PROB ?= 0.002
EVENT_RATE ?= 2

.PHONY: setup lint test data train evaluate up down stream-demo report reports-check ci-smoke plots validate-manifests
setup:
	bash scripts/setup.sh
lint:
	$(RUN) ruff check .
	$(RUN) ruff format --check .
test:
	mkdir -p results
	$(RUN) pytest --junitxml=results/phase_e_tests.xml

ci-smoke:
	$(RUN) python -m scripts.ci_smoke

validate-manifests:
	$(RUN) python -m scripts.validate_manifests

data:
	$(RUN) python -m feature_engineering.build_training_data --n-events $(N_EVENTS) --seed $(SEED) --anomaly-prob $(ANOMALY_PROB) --event-rate $(EVENT_RATE)

train:
	$(RUN) python -m training.train_ensemble $(TRAIN_ARGS)
evaluate:
	$(RUN) python -m training.evaluate $(EVALUATE_ARGS)
up:
	$(RUN) python -m scripts.prepare_serving
	$(COMPOSE) up -d --build kafka mlflow bootstrap spark-streaming-infer dashboard
stream-demo:
	$(COMPOSE) run --rm runner python -m streaming_inference.streaming_pipeline_verify --mode smoke $(STREAM_ARGS)
down:
	$(RUN) python -m scripts.stop_local_stack
report:
	$(RUN) python -m scripts.publication
reports-check:
	$(RUN) python -m scripts.publication --check
# Plot regeneration also needs the ignored raw predictions and local MLflow store.
plots:
	$(RUN) python -m training.report
	@if [ -f results/streaming_metrics.json ]; then $(RUN) python -m streaming_inference.report; fi
