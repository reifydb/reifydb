# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-slow

test-slow:
	@echo "🐢 Running the slow tests that test skips..."
	cd $(TEST_REGRESSION_DIR) && $(MAKE) test-slow
	cd $(TEST_CRATE_DIR) && $(MAKE) test-slow
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) test-slow
	cd $(TEST_CHAOS_DIR) && $(MAKE) test-slow
