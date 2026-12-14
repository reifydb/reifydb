# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# ReifyDB Examples Makefile
# Run any example with: make <example-name>

PROFILE ?= gate

.PHONY: help
help:
	@echo "ReifyDB Examples - Available targets:"
	@echo ""
	@echo "Basic Examples:"
	@echo "  make basic-hello-world   - Simple hello world example"
	@echo "  make basic-tables        - Create and define table, namespaces"
	@echo "  make basic-enums         - Enum types (sum types / tagged unions)"
	@echo "  make basic-events-and-handlers - Events and handlers (CREATE EVENT, CREATE HANDLER, DISPATCH)"
	@echo ""
	@echo "RQL (Query Language) Examples:"
	@echo "  make rql-from            - FROM operator: loading data from inline arrays and tables"
	@echo "  make rql-map             - MAP operator: projection and computed fields"
	@echo "  make rql-filter          - FILTER operator: filtering data with conditions"
	@echo "  make rql-sort            - SORT operator: sorting results"
	@echo "  make rql-take            - TAKE operator: limiting results"
	@echo "  make rql-aggregate       - AGGREGATE operator: aggregation functions"
	@echo "  make rql-join            - JOIN operator: different join types"
	@echo "  make rql-arithmetic      - Arithmetic expressions in queries"
	@echo "  make rql-comparison      - Comparison operators (==, !=, <, >, <=, >=)"
	@echo "  make rql-logical         - Logical operators (and, or, not, xor)"
	@echo ""
	@echo "Export / Import Examples:"
	@echo "  make export-roundtrip         - Full backup/clone: export all, import into a fresh DB"
	@echo "  make export-schema-data-split - Two-phase migrate: schema_only then data_only"
	@echo "  make export-selective         - Narrow by namespace / shape / kind (+ dependency closure)"
	@echo "  make export-tuning            - batch_size and if_not_exists idempotency"
	@echo ""
	@echo "Queue Examples:"
	@echo "  make queue-enqueue-claim - Declare a queue, enqueue with INSERT, claim and ack a job"
	@echo "  make queue-extend-lease  - A long job extends its lease before the deadline passes"
	@echo "  make queue-retry         - retry attempts and backoff: err puts a job back, then buries it"
	@echo "  make queue-dead-replay   - dead buries a job, queue::replay puts it back"
	@echo "  make queue-ordered       - ordered_by: one job in flight per key, siblings park"
	@echo "  make queue-partitions    - partition by: two workers claiming side by side"
	@echo "  make queue-deduplication - deduplicate: a retrying producer enqueues once"
	@echo "  make queue-delayed       - not_before: a job invisible to claim until it comes due"
	@echo "  make queue-introspection - system::queues and system::queue::partitions for operators"
	@echo "  make queue-long-poll     - claim_wait: a worker parks until a producer inserts"
	@echo ""
	@echo "Durable Subscription Examples:"
	@echo "  make durable-subscription-consume-in-process - Consume with a callback, retry, survive a restart"
	@echo ""
	@echo "Interceptor Examples:"
	@echo "  make intercept-table-view    - Table and view interceptors (pre/post hooks)"
	@echo ""
	@echo "Subscription Examples:"
	@echo "  make subscription-cursor  - Pull-based subscription cursor (commit log data consumption)"
	@echo ""
	@echo "Replication Examples:"
	@echo "  make replication-basic    - commit-log-based primary/replica replication"
	@echo ""
	@echo "Utility targets:"
	@echo "  make run-all             - Run all examples in order (by directory, then by filename)"
	@echo "  make list                - List all available example binaries"
	@echo "  make clean               - Clean build artifacts"
	@echo "  make build               - Build all examples"

# Basic Examples
.PHONY: basic-hello-world
basic-hello-world:
	cargo run --release --bin basic-hello-world

.PHONY: basic-tables
basic-tables:
	cargo run --release --bin basic-tables

.PHONY: basic-enums
basic-enums:
	cargo run --release --bin basic-enums

.PHONY: basic-events-and-handlers
basic-events-and-handlers:
	cargo run --release --bin basic-events-and-handlers

# RQL Examples
.PHONY: rql-from
rql-from:
	cargo run --release --bin rql-from

.PHONY: rql-map
rql-map:
	cargo run --release --bin rql-map

.PHONY: rql-filter
rql-filter:
	cargo run --release --bin rql-filter

.PHONY: rql-sort
rql-sort:
	cargo run --release --bin rql-sort

.PHONY: rql-take
rql-take:
	cargo run --release --bin rql-take

.PHONY: rql-aggregate
rql-aggregate:
	cargo run --release --bin rql-aggregate

.PHONY: rql-join
rql-join:
	cargo run --release --bin rql-join

.PHONY: rql-arithmetic
rql-arithmetic:
	cargo run --release --bin rql-arithmetic

.PHONY: rql-comparison
rql-comparison:
	cargo run --release --bin rql-comparison

.PHONY: rql-logical
rql-logical:
	cargo run --release --bin rql-logical

# Export / Import Examples
.PHONY: export-roundtrip
export-roundtrip:
	RUST_LOG=info cargo run --release --bin export-roundtrip

.PHONY: export-schema-data-split
export-schema-data-split:
	RUST_LOG=info cargo run --release --bin export-schema-data-split

.PHONY: export-selective
export-selective:
	RUST_LOG=info cargo run --release --bin export-selective

.PHONY: export-tuning
export-tuning:
	RUST_LOG=info cargo run --release --bin export-tuning

# Interceptor Examples
.PHONY: queue-enqueue-claim
queue-enqueue-claim:
	cargo run --release --bin queue-enqueue-claim

.PHONY: queue-extend-lease
queue-extend-lease:
	cargo run --release --bin queue-extend-lease

.PHONY: queue-retry
queue-retry:
	cargo run --release --bin queue-retry

.PHONY: queue-dead-replay
queue-dead-replay:
	cargo run --release --bin queue-dead-replay

.PHONY: queue-ordered
queue-ordered:
	cargo run --release --bin queue-ordered

.PHONY: queue-partitions
queue-partitions:
	cargo run --release --bin queue-partitions

.PHONY: queue-deduplication
queue-deduplication:
	cargo run --release --bin queue-deduplication

.PHONY: queue-delayed
queue-delayed:
	cargo run --release --bin queue-delayed

.PHONY: queue-introspection
queue-introspection:
	cargo run --release --bin queue-introspection

.PHONY: queue-long-poll
queue-long-poll:
	cargo run --release --bin queue-long-poll

.PHONY: durable-subscription-consume-in-process
durable-subscription-consume-in-process:
	RUST_LOG=info cargo run --release --bin durable-subscription-consume-in-process

.PHONY: intercept-table-view
intercept-table-view:
	RUST_LOG=info cargo run --release --bin intercept-table-view

# Replication Examples
.PHONY: replication-basic
replication-basic:
	RUST_LOG=info cargo run --release --bin replication-basic

# Define example groups
BASIC_EXAMPLES := basic-hello-world basic-tables basic-enums basic-events-and-handlers
RQL_EXAMPLES := rql-from rql-map rql-filter rql-sort rql-take rql-aggregate rql-join rql-arithmetic rql-comparison rql-logical
QUEUE_EXAMPLES := queue-enqueue-claim queue-extend-lease queue-retry queue-dead-replay queue-ordered queue-partitions queue-deduplication queue-delayed queue-introspection queue-long-poll
DURABLE_SUBSCRIPTION_EXAMPLES := durable-subscription-consume-in-process
INTERCEPT_EXAMPLES := intercept-table-view
EXPORT_EXAMPLES := export-roundtrip export-schema-data-split export-selective export-tuning
# Run all examples in order (by directory, then by filename)
.PHONY: run-all
run-all:
	@echo "Running all examples in order..."
	@echo ""
	@failed_examples=""; \
	panic_messages=""; \
	first_error=0; \
	echo "=== Basic Examples ==="; \
	echo ""; \
	for example in $(BASIC_EXAMPLES); do \
		echo "--- Running $$example ---"; \
		if cargo run --profile $(PROFILE) --bin $$example; then \
			true; \
		else \
			exit_code=$$?; \
			output=$$(cargo run --profile $(PROFILE) --bin $$example 2>&1); \
			panic=$$(echo "$$output" | grep -A2 "panicked at" | head -3 || echo "Unknown error"); \
			[ $$first_error -eq 0 ] && first_error=$$exit_code; \
			failed_examples="$$failed_examples $$example"; \
			panic_messages="$$panic_messages\n$$example:\n$$panic\n"; \
		fi; \
		echo ""; \
	done; \
	echo "=== RQL Examples ==="; \
	echo ""; \
	for example in $(RQL_EXAMPLES); do \
		echo "--- Running $$example ---"; \
		if cargo run --profile $(PROFILE) --bin $$example; then \
			true; \
		else \
			exit_code=$$?; \
			output=$$(cargo run --profile $(PROFILE) --bin $$example 2>&1); \
			panic=$$(echo "$$output" | grep -A2 "panicked at" | head -3 || echo "Unknown error"); \
			[ $$first_error -eq 0 ] && first_error=$$exit_code; \
			failed_examples="$$failed_examples $$example"; \
			panic_messages="$$panic_messages\n$$example:\n$$panic\n"; \
		fi; \
		echo ""; \
	done; \
	echo "=== Queue Examples ==="; \
	echo ""; \
	for example in $(QUEUE_EXAMPLES); do \
		echo "--- Running $$example ---"; \
		if RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example; then \
			true; \
		else \
			exit_code=$$?; \
			output=$$(RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example 2>&1); \
			panic=$$(echo "$$output" | grep -A2 "panicked at" | head -3 || echo "Unknown error"); \
			[ $$first_error -eq 0 ] && first_error=$$exit_code; \
			failed_examples="$$failed_examples $$example"; \
			panic_messages="$$panic_messages\n$$example:\n$$panic\n"; \
		fi; \
		echo ""; \
	done; \
	echo "=== Durable Subscription Examples ==="; \
	echo ""; \
	for example in $(DURABLE_SUBSCRIPTION_EXAMPLES); do \
		echo "--- Running $$example ---"; \
		if RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example; then \
			true; \
		else \
			exit_code=$$?; \
			output=$$(RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example 2>&1); \
			panic=$$(echo "$$output" | grep -A2 "panicked at" | head -3 || echo "Unknown error"); \
			[ $$first_error -eq 0 ] && first_error=$$exit_code; \
			failed_examples="$$failed_examples $$example"; \
			panic_messages="$$panic_messages\n$$example:\n$$panic\n"; \
		fi; \
		echo ""; \
	done; \
	echo "=== Interceptor Examples ==="; \
	echo ""; \
	for example in $(INTERCEPT_EXAMPLES); do \
		echo "--- Running $$example ---"; \
		if RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example; then \
			true; \
		else \
			exit_code=$$?; \
			output=$$(RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example 2>&1); \
			panic=$$(echo "$$output" | grep -A2 "panicked at" | head -3 || echo "Unknown error"); \
			[ $$first_error -eq 0 ] && first_error=$$exit_code; \
			failed_examples="$$failed_examples $$example"; \
			panic_messages="$$panic_messages\n$$example:\n$$panic\n"; \
		fi; \
		echo ""; \
	done; \
	echo "=== Export Examples ==="; \
	echo ""; \
	for example in $(EXPORT_EXAMPLES); do \
		echo "--- Running $$example ---"; \
		if RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example; then \
			true; \
		else \
			exit_code=$$?; \
			output=$$(RUST_LOG=info cargo run --profile $(PROFILE) --bin $$example 2>&1); \
			panic=$$(echo "$$output" | grep -A2 "panicked at" | head -3 || echo "Unknown error"); \
			[ $$first_error -eq 0 ] && first_error=$$exit_code; \
			failed_examples="$$failed_examples $$example"; \
			panic_messages="$$panic_messages\n$$example:\n$$panic\n"; \
		fi; \
		echo ""; \
	done; \
	echo "========================================"; \
	echo "=== TEST SUMMARY ==="; \
	echo "========================================"; \
	if [ -z "$$failed_examples" ]; then \
		echo "✓ All examples passed successfully!"; \
	else \
		echo "✗ Failed examples:"; \
		for example in $$failed_examples; do \
			echo "  - $$example"; \
		done; \
		echo ""; \
		echo "Panic messages:"; \
		echo -e "$$panic_messages"; \
		echo "Exit code: $$first_error"; \
		exit $$first_error; \
	fi

# Utility targets
.PHONY: list
list:
	@echo "Available example binaries:"
	@cargo metadata --format-version 1 --no-deps | \
		jq -r '.packages[] | select(.name == "examples") | .targets[] | select(.kind[] == "bin") | .name' | \
		sort | \
		sed 's/^/  - /'

.PHONY: clean
clean:
	cargo clean

.PHONY: build
build:
	cargo build --release --bins