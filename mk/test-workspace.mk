# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# Workspace Testing (all workspace tests)
# =============================================================================

# Number of times to repeat test-workspace. Default 1; set REPEAT=K to repeat K times,
# stopping at the first failure and reporting the iteration number.
REPEAT ?= 1

WORKSPACE_TEST_SET = --workspace --features "reifydb-testing/column"

SHARED_DEPS = --target x86_64-unknown-linux-gnu --config $(CURDIR)/.cargo/shared-deps.toml

.PHONY: test-workspace
test-workspace:
	@total_start=$$(date +%s); \
	for i in $$(seq 1 $(REPEAT)); do \
		iter_start=$$(date +%s); \
		if [ $(REPEAT) -gt 1 ]; then \
			echo ""; \
			echo "==> [iter $$i/$(REPEAT)] starting at $$(date -Iseconds)"; \
		fi; \
		echo "🔨 Building examples..."; \
		MAKEFLAGS= cargo build --profile $(PROFILE) $(SHARED_DEPS) $(WORKSPACE_TEST_SET) --examples $(CARGO_OFFLINE) || { \
			rc=$$?; \
			iter_end=$$(date +%s); \
			total_end=$$(date +%s); \
			echo ""; \
			echo "==> FAILED at iteration $$i/$(REPEAT) (exit=$$rc, iter=$$((iter_end - iter_start))s, elapsed=$$((total_end - total_start))s)"; \
			exit $$rc; \
		}; \
		echo "🧪 Running workspace tests..."; \
		MAKEFLAGS= cargo nextest run --cargo-profile $(PROFILE) $(SHARED_DEPS) $(if $(SUITE),-p reifydb-$(SUITE),$(WORKSPACE_TEST_SET)) --no-fail-fast --status-level fail --final-status-level fail $(CARGO_OFFLINE) || { \
			rc=$$?; \
			iter_end=$$(date +%s); \
			total_end=$$(date +%s); \
			echo ""; \
			echo "==> FAILED at iteration $$i/$(REPEAT) (exit=$$rc, iter=$$((iter_end - iter_start))s, elapsed=$$((total_end - total_start))s)"; \
			exit $$rc; \
		}; \
		iter_end=$$(date +%s); \
		if [ $(REPEAT) -gt 1 ]; then \
			echo "==> [iter $$i/$(REPEAT)] OK ($$((iter_end - iter_start))s)"; \
		fi; \
	done; \
	if [ $(REPEAT) -gt 1 ]; then \
		total_end=$$(date +%s); \
		echo ""; \
		echo "==> ALL $(REPEAT) iterations PASSED (total=$$((total_end - total_start))s)"; \
	fi
	@$(MAKE) --no-print-directory sweep-auto
