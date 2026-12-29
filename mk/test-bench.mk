# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# Benchmark Testing Makefile
# =============================================================================

# Benchmark targets
.PHONY: bench bench-all bench-query bench-query-help bench-txn bench-txn-help
.PHONY: bench-done-until bench-done-until-help bench-queue bench-queue-help bench-ring

bench: bench-all

bench-all:
	@echo "🏃‍♂️ Running all ReifyDB benchmarks..."
	cargo bench -p reifydb-benches $(CARGO_OFFLINE)

# Passed to the benchmarks as environment variables. Unset ones export as empty strings, which every
# benchmark reads as "use the default" - so listing a variable here never pins its axis.
export SCENARIO QUERY TRANSPORTS IDENTITIES SCALES THREADS
export ITERATIONS BUDGET_SECONDS WARMUP REPEATS WIRE_FORMAT
export LAYOUTS MATRIX
export PHASES PIPELINE_OPS BURST_OPS WAIT_OPS
export MODES CLAIM WORKERS PARTITIONS BATCH DEPTH RATE SECONDS KEYS LEASE_SECONDS WAIT_MILLIS
export CAPS WORKLOADS COMMITS TTL_DRAIN_SECONDS

bench-query:
	@echo "🏃‍♂️ Running query pipeline benchmarks..."
	cargo bench -p reifydb-benches --bench query $(CARGO_OFFLINE)

bench-query-help:
	@echo ""
	@echo "  make bench-query [VAR=value ...]"
	@echo ""
	@echo "  Matrix axes (comma-separated; every combination is run)"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "SCENARIO"   "one scenario name (default: all)"
	@printf "  %-16s %s\n" "QUERY"      "one named query within the scenario (default: all)"
	@printf "  %-16s %s\n" "TRANSPORTS" "embedded,http,ws,grpc (default: all four)"
	@printf "  %-16s %s\n" "IDENTITIES" "anonymous,root,system (default: all three)"
	@printf "  %-16s %s\n" "SCALES"     "seeded row counts (default: 10000,100000)"
	@printf "  %-16s %s\n" "THREADS"    "concurrent workers (default: 1,4,16)"
	@echo ""
	@echo "  Tuning knobs"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "ITERATIONS"     "requests per sample (default: 20000)"
	@printf "  %-16s %s\n" "BUDGET_SECONDS" "wall-clock cap per sample (default: 3)"
	@printf "  %-16s %s\n" "WARMUP"         "unmeasured requests first (default: 200)"
	@printf "  %-16s %s\n" "REPEATS"        "samples per cell, median wins (default: 5)"
	@printf "  %-16s %s\n" "WIRE_FORMAT"    "rbcf or results; grpc requires rbcf (default: rbcf)"
	@echo ""
	@echo "  Examples"
	@echo "  ───────────────────────────────────────────────────────────────"
	@echo "  make bench-query TRANSPORTS=embedded"
	@echo "  make bench-query SCENARIO=scan IDENTITIES=root,anonymous THREADS=1"
	@echo "  make bench-query SCENARIO=read TRANSPORTS=http SCALES=100000 REPEATS=1"
	@echo ""
	@echo "  Each result prints a repro= line pinning that exact cell, so a slow"
	@echo "  combination can be rerun on its own as many times as needed."
	@echo ""

bench-txn:
	@echo "🏃‍♂️ Running transaction benchmarks..."
	cargo bench -p reifydb-benches --bench txn $(CARGO_OFFLINE)

bench-txn-help:
	@echo ""
	@echo "  make bench-txn [VAR=value ...]"
	@echo ""
	@echo "  Matrix axes (comma-separated)"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "LAYOUTS" "shared_table,table_per_thread (default: both, or"
	@printf "  %-16s %s\n" ""        "shared_table alone once THREADS or MATRIX narrows the run)"
	@printf "  %-16s %s\n" "THREADS" "concurrent writers (default: 1,2,4,8,12,16,24,32)"
	@printf "  %-16s %s\n" "WAL"     "log,nop commit log (default: log)"
	@echo ""
	@echo "  Tuning knobs"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "ITERATIONS" "transactions per thread, max 1000000 (default: 50000)"
	@printf "  %-16s %s\n" "REPEATS"    "samples per cell, median wins (default: 5)"
	@printf "  %-16s %s\n" "MATRIX"     "set to sweep only the contended 16,24,32 range"
	@echo ""
	@echo "  Examples"
	@echo "  ───────────────────────────────────────────────────────────────"
	@echo "  make bench-txn THREADS=16"
	@echo "  make bench-txn LAYOUTS=table_per_thread THREADS=8,16 ITERATIONS=5000"
	@echo ""

bench-done-until:
	@echo "🏃‍♂️ Running done-until benchmarks..."
	cargo bench -p reifydb-benches --bench done_until $(CARGO_OFFLINE)

bench-done-until-help:
	@echo ""
	@echo "  make bench-done-until [VAR=value ...]"
	@echo ""
	@echo "  Matrix axes (comma-separated)"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "PHASES" "pipeline,pipeline_with_advancer,burst,burst_with_advancer,"
	@printf "  %-16s %s\n" ""       "wait_fast_path,mixed_poll (default: all six)"
	@printf "  %-16s %s\n" "THREADS" "overrides each selected phase's own sweep"
	@echo ""
	@echo "  Tuning knobs"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "PIPELINE_OPS" "ops for pipeline and mixed_poll (default: 1000000)"
	@printf "  %-16s %s\n" "BURST_OPS"    "ops per thread for burst phases (default: 5000)"
	@printf "  %-16s %s\n" "WAIT_OPS"     "ops for wait_fast_path (default: 1000000)"
	@echo ""
	@echo "  Examples"
	@echo "  ───────────────────────────────────────────────────────────────"
	@echo "  make bench-done-until PHASES=pipeline THREADS=16"
	@echo "  make bench-done-until PHASES=burst,burst_with_advancer BURST_OPS=1000"
	@echo ""

bench-ring:
	@echo "Running ring buffer benchmarks..."
	cargo bench -p reifydb-benches --bench ring $(CARGO_OFFLINE)

bench-queue:
	@echo "🏃‍♂️ Running queue benchmarks..."
	cargo bench -p reifydb-benches --bench queue $(CARGO_OFFLINE)

bench-queue-help:
	@echo ""
	@echo "  make bench-queue [VAR=value ...]"
	@echo ""
	@echo "  Matrix axes (comma-separated; every combination is run)"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "MODES"      "drain,steady (default: both)"
	@printf "  %-16s %s\n" "CLAIM"      "poll,longpoll (default: both; drain+longpoll is skipped)"
	@printf "  %-16s %s\n" "TRANSPORTS" "embedded,http,ws,grpc (default: all four)"
	@printf "  %-16s %s\n" "WORKERS"    "concurrent claim/ack workers (default: 1,4,16,32)"
	@printf "  %-16s %s\n" "PARTITIONS" "distinct partition values, 1 means unpartitioned (default: 1,16,128)"
	@echo ""
	@echo "  Tuning knobs"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-16s %s\n" "BATCH"          "items per claim call (default: 10)"
	@printf "  %-16s %s\n" "DEPTH"          "items pre-filled in drain mode (default: 10000)"
	@printf "  %-16s %s\n" "RATE"           "items per second enqueued in steady mode (default: 20000)"
	@printf "  %-16s %s\n" "SECONDS"        "steady mode producer window (default: 3)"
	@printf "  %-16s %s\n" "KEYS"           "distinct ordered_by keys, 0 leaves the queue unkeyed (default: 0)"
	@printf "  %-16s %s\n" "LEASE_SECONDS"  "claim lease ttl (default: 30)"
	@printf "  %-16s %s\n" "WAIT_MILLIS"    "how long a longpoll claim parks for (default: 1000)"
	@printf "  %-16s %s\n" "BUDGET_SECONDS" "wall-clock cap on the drain (default: 30)"
	@printf "  %-16s %s\n" "REPEATS"        "samples per cell, median wins (default: 5)"
	@printf "  %-16s %s\n" "WIRE_FORMAT"    "rbcf or results; grpc requires rbcf (default: rbcf)"
	@echo ""
	@echo "  Examples"
	@echo "  ───────────────────────────────────────────────────────────────"
	@echo "  make bench-queue MODES=steady TRANSPORTS=embedded"
	@echo "  make bench-queue MODES=drain WORKERS=1,8 PARTITIONS=16 REPEATS=1"
	@echo "  make bench-queue KEYS=64 PARTITIONS=1 MODES=steady RATE=5000"
	@echo "  make bench-queue MODES=steady CLAIM=poll,longpoll TRANSPORTS=embedded"
	@echo ""
	@echo "  section=jobs is the headline: ops_per_sec is jobs acked per second, and its"
	@echo "  percentiles are enqueue->ack in steady mode, claim latency in drain mode."
	@echo "  section=delay is enqueue->claim, the queueing delay. Every run asserts no"
	@echo "  duplicate claims, no lost items, and per-key order when KEYS is set."
	@echo ""
	@echo "  CLAIM=poll and CLAIM=longpoll issue the same parameterised claim and differ"
	@echo "  only in wait_for, so section=claim empty= is the poll tax long-poll removes."
	@echo "  wait_for drops to zero once the producer stops, so a parked worker never"
	@echo "  inflates the measured window."
	@echo ""

# Benchmark utilities
.PHONY: bench-report

bench-report:
	@echo "📈 Benchmark results:"
	@if [ -d "$(CARGO_TARGET_DIR)/bench-results" ]; then \
		ls -t "$(CARGO_TARGET_DIR)/bench-results" | head -20; \
	else \
		echo "No benchmark results found. Run 'make bench' first."; \
	fi
