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
test-rust-limit:
	@echo "🧪 Running limit tests..."
	@MAKEFLAGS= cargo nextest run --cargo-profile $(PROFILE) $(WORKSPACE_TEST_SET) -E 'package(tests-limit)' --no-fail-fast --status-level fail --final-status-level fail $(CARGO_OFFLINE)
	@$(MAKE) --no-print-directory sweep-auto

# Run regression tests  
test-rust-regression:
	@echo "🧪 Running regression tests..."
	@MAKEFLAGS= cargo nextest run --cargo-profile $(PROFILE) $(WORKSPACE_TEST_SET) -E 'package(tests-regression)' --no-fail-fast --status-level fail --final-status-level fail $(CARGO_OFFLINE)
	@$(MAKE) --no-print-directory sweep-auto

# Run integration tests
test-rust-integration:
	@echo "🧪 Running integration tests..."
	@MAKEFLAGS= cargo nextest run --cargo-profile $(PROFILE) $(WORKSPACE_TEST_SET) -E 'package(tests-integration)' --no-fail-fast --status-level fail --final-status-level fail $(CARGO_OFFLINE)
	@$(MAKE) --no-print-directory sweep-auto
