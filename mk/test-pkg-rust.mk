# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# Rust Package Testing (pkg/rust tests)
# =============================================================================

.PHONY: test-pkg-rust test-rust-limit test-rust-regression test-rust-integration

# Run all pkg/rust tests
test-pkg-rust: test-rust-limit test-rust-regression test-rust-integration
	@echo "✅ All pkg/rust tests completed!"

# Run limit tests
test-rust-limit: workspace-test-list
	@echo "🧪 Running limit tests..."
	@$(WORKSPACE_TEST_RUN) -E 'package(tests-limit)$(SERVER_FILTER)' --no-fail-fast --status-level fail --final-status-level fail
	@$(MAKE) --no-print-directory sweep-auto

# Run regression tests  
test-rust-regression: workspace-test-list
	@echo "🧪 Running regression tests..."
	@$(WORKSPACE_TEST_RUN) -E 'package(tests-regression)$(SERVER_FILTER)' --no-fail-fast --status-level fail --final-status-level fail
	@$(MAKE) --no-print-directory sweep-auto

# Run integration tests
test-rust-integration: workspace-test-list
	@echo "🧪 Running integration tests..."
	@$(WORKSPACE_TEST_RUN) -E 'package(tests-integration)$(SERVER_FILTER)' --no-fail-fast --status-level fail --final-status-level fail
	@$(MAKE) --no-print-directory sweep-auto
