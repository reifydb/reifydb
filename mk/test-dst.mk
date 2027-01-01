# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-dst

test-dst: test-sim test-query
	@echo "🎲 Running the other REIFYDB_DST=1 tests that test skips..."
	cd $(TEST_REGRESSION_DIR) && $(MAKE) test-dst
	cd $(TEST_CHAOS_DIR) && $(MAKE) test-dst
	cd $(TEST_SUITE_DIR) && $(MAKE) test-dst
	cd $(TEST_CRATE_DIR) && $(MAKE) test-dst
	@$(MAKE) --no-print-directory sweep-auto
