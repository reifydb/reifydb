# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# DST (Deterministic Simulation Testing)
# =============================================================================

DST_TEST_EXCLUDES := --exclude reifydb-benches --exclude reifydb-sub-server-grpc \
	--exclude reifydb-sub-server-ws --exclude tests-regression --exclude tests-os-threads

.PHONY: test-dst test-dst-workspace
test-dst: test-dst-workspace
	cd $(TEST_DST_DIR) && $(MAKE) test
	@$(MAKE) --no-print-directory sweep-auto

test-dst-workspace:
	@echo "🧪 Running DST tests..."
	MAKEFLAGS= REIFYDB_DST=1 cargo nextest run --cargo-profile gate-dst --workspace \
		$(DST_EXCLUDES) $(DST_TEST_EXCLUDES) --all-targets --profile dst --no-fail-fast $(CARGO_OFFLINE)
	MAKEFLAGS= REIFYDB_DST=1 cargo nextest run --cargo-profile gate-dst \
		-p tests-regression --test embedded --profile dst --no-fail-fast $(CARGO_OFFLINE)
	@$(MAKE) --no-print-directory sweep-auto
