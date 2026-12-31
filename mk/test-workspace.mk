# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# Workspace Testing (all workspace tests)
# =============================================================================

# Number of times to repeat test-workspace. Default 1; set REPEAT=K to repeat K times,
# stopping at the first failure and reporting the iteration number.
REPEAT ?= 1

WORKSPACE_TEST_SET = --workspace --features "reifydb-testing/column" $(TEST_DYLIB_FLAGS)

SERVER_TESTS := (package(=reifydb-client) and kind(test) and not test(/^wire_format_(conformance|validation)::/)) or (package(=reifydb) and test(/^ws_(keepalive|stream_acceptor)::/)) or (package(=tests-regression) and test(/^(http|grpc|ws|authz_revoked|ws_auth_identity)::/)) or (package(=reifydb-uptime-backend) and test(/^probe_wire::/))
SERVER_FILTER_skip := not ($(SERVER_TESTS))
SERVER_FILTER_only := ($(SERVER_TESTS))
SERVER_FILTER := $(if $(SERVER), and $(SERVER_FILTER_$(SERVER)),)

WORKSPACE_TEST_LIST := $(CARGO_TARGET_DIR)/workspace-binaries.json
WORKSPACE_TEST_RUN := MAKEFLAGS= cargo nextest run --binaries-metadata $(WORKSPACE_TEST_LIST)

# Two lanes write this list at the same time, so it must appear whole or not at all.
WORKSPACE_TEST_PART := $(WORKSPACE_TEST_LIST).$(firstword $(MAKECMDGOALS))

.PHONY: workspace-test-list
workspace-test-list:
	@echo "🔨 Building workspace tests and examples..."
	@mkdir -p $(CARGO_TARGET_DIR)
	@MAKEFLAGS= cargo nextest list --cargo-profile $(PROFILE) $(WORKSPACE_TEST_SET) $(CARGO_OFFLINE) --list-type binaries-only --message-format json > $(WORKSPACE_TEST_PART)
	@mv $(WORKSPACE_TEST_PART) $(WORKSPACE_TEST_LIST)

.PHONY: workspace-examples
workspace-examples:
	@echo "🔨 Building examples..."
	@MAKEFLAGS= cargo build --profile $(PROFILE) $(WORKSPACE_TEST_SET) --examples $(CARGO_OFFLINE)

.PHONY: test-workspace
test-workspace: $(if $(SUITE),workspace-examples,workspace-test-list)
	@total_start=$$(date +%s); \
	for i in $$(seq 1 $(REPEAT)); do \
		iter_start=$$(date +%s); \
		if [ $(REPEAT) -gt 1 ]; then \
			echo ""; \
			echo "==> [iter $$i/$(REPEAT)] starting at $$(date -Iseconds)"; \
		fi; \
		echo "🧪 Running workspace tests..."; \
		$(if $(SUITE),MAKEFLAGS= cargo nextest run --cargo-profile $(PROFILE) -p reifydb-$(SUITE) $(CARGO_OFFLINE),$(WORKSPACE_TEST_RUN) $(if $(SERVER),-E 'all()$(SERVER_FILTER)',)) --no-fail-fast --status-level fail --final-status-level fail || { \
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
