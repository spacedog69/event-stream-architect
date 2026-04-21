# Event Stream Architect — convenience targets.
#
# Typical local flow:
#   make up          # start Redpanda
#   make produce     # fire synthetic events at the broker
#   make sink-wide   # run a streaming sink (in another shell)
#   make benchmark   # compare sinks
#   make down        # stop broker

SHELL := /bin/bash

KAFKA_BOOTSTRAP ?= localhost:19092
KAFKA_TOPIC     ?= martech_events
RATE            ?= 2000
TOTAL           ?= 200000

PACKAGES := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1

export KAFKA_BOOTSTRAP
export KAFKA_TOPIC

.PHONY: help up down logs produce sink-wide sink-dim sink-norm benchmark clean fmt lint test

help:
	@echo "Targets:"
	@echo "  up          Start Redpanda + console (docker compose)"
	@echo "  down        Stop and wipe local broker state"
	@echo "  produce     Send synthetic MarTech events to Kafka"
	@echo "  sink-wide   Run the wide-event Spark sink"
	@echo "  sink-dim    Run the dimensional (star schema) Spark sink"
	@echo "  sink-norm   Run the normalised (3NF) Spark sink"
	@echo "  benchmark   Benchmark all 3 sinks on reference queries"
	@echo "  clean       Remove local Parquet output + checkpoints"
	@echo "  fmt/lint    Ruff format / lint"
	@echo "  test        Pytest"

up:
	docker compose up -d
	@echo "Broker:  localhost:19092"
	@echo "Console: http://localhost:8080"

down:
	docker compose down -v

logs:
	docker compose logs -f redpanda

produce:
	python scripts/producer.py --kafka $(KAFKA_BOOTSTRAP) --topic $(KAFKA_TOPIC) \
	    --rate $(RATE) --total $(TOTAL)

sink-wide:
	spark-submit --packages $(PACKAGES) streaming/sink_wide_event.py

sink-dim:
	spark-submit --packages $(PACKAGES) streaming/sink_dimensional.py

sink-norm:
	spark-submit --packages $(PACKAGES) streaming/sink_normalised.py

benchmark:
	python scripts/benchmark.py

clean:
	rm -rf data/streaming data/checkpoints data/benchmark_results.*

fmt:
	ruff format .

lint:
	ruff check .

test:
	pytest -q
