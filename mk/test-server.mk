# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-server test-server-only

test-server:
	@echo "🌐 Running the server tests that test skips..."
	@$(MAKE) --no-print-directory test-server-only SERVER=only
	@$(MAKE) --no-print-directory sweep-auto

test-server-only: export SWEEP_SKIP := 1
test-server-only: test-workspace test-rust-regression
	@$(MAKE) -C pkg/projects/uptime test-backend WORKSPACE_TEST_LIST='$(WORKSPACE_TEST_LIST)' SERVER_FILTER='$(SERVER_FILTER)'
	cd $(TEST_SUITE_DIR) && $(MAKE) test WASM=skip
	cd $(TEST_CRATE_DIR) && $(MAKE) test WASM=skip
	cd $(TEST_REGRESSION_DIR) && $(MAKE) test DST=skip
