.PHONY: help install check test sql batch kafka-up topics kafka-down validator streaming producer inspect-topic clean clean-all

help:
	@echo "Available targets:"
	@echo "  make install                  Install Python dependencies"
	@echo "  make check                    Run dependency-light smoke checks"
	@echo "  make test                     Alias for make check"
	@echo "  make sql DB=<database>        Run Q1 PostgreSQL schema, load, and analytics"
	@echo "  make batch                    Run Q3 PySpark batch analytics"
	@echo "  make kafka-up                 Start local Kafka and create topics"
	@echo "  make topics                   Create Kafka topics only"
	@echo "  make validator                Run Q2 Kafka validator consumer"
	@echo "  make streaming                Run Q3 Spark Structured Streaming with console output"
	@echo "  make producer                 Run Kafka order producer"
	@echo "  make inspect-topic TOPIC=<t>  Inspect a Kafka topic"
	@echo "  make clean                    Remove generated outputs/checkpoints/caches"
	@echo "  make clean-all                Remove all outputs, including reference summaries"

install:
	python -m pip install -r requirements.txt

check:
	./scripts/check_project.sh

test: check

sql:
	./scripts/run_sql.sh $(DB)

batch:
	./scripts/run_batch.sh

kafka-up:
	./scripts/start_kafka.sh

topics:
	./scripts/create_topics.sh

kafka-down:
	./scripts/stop_kafka.sh

validator:
	./scripts/run_validator_consumer.sh

streaming:
	./scripts/run_streaming.sh --console

producer:
	./scripts/run_producer.sh

inspect-topic:
	./scripts/inspect_topic.sh $(TOPIC) $(MAX_MESSAGES)

clean:
	./scripts/clean_outputs.sh

clean-all:
	./scripts/clean_outputs.sh --all
