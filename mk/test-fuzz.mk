# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-fuzz test-fuzz-suites test-fuzz-replay

test-fuzz: test-fuzz-suites test-fuzz-replay

test-fuzz-suites:
	@echo "🔬 Running fuzz check tests..."
	cd $(TEST_FUZZ_DIR) && $(MAKE) test-suites
	@$(MAKE) --no-print-directory sweep-auto

test-fuzz-replay:
	@echo "🔬 Replaying fuzz crash files..."
	cd $(TEST_FUZZ_DIR) && $(MAKE) test-replay
	@$(MAKE) --no-print-directory sweep-auto
