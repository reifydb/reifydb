# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# ReifyDB Main Makefile
# =============================================================================

# Configuration
$(shell prlimit --core=1 --pid $$PPID)
TEST_SUITE_DIR ?= ../testsuite
TEST_REFERENCE_DIR ?= ../testreference
TEST_CHAOS_DIR ?= ../testchaos
TEST_CRATE_DIR ?= ../testcrate
TEST_REGRESSION_DIR ?= ../testregression
TEST_QUERY_DIR ?= ../testquery
TEST_GRAPHQL_DIR ?= ../testgraphql
TEST_SIM_DIR ?= ../testsim
TEST_FUZZ_DIR ?= ../testfuzz
EXTERNAL_DIR ?= ../external
TEST_PKG_DIR := ./pkg

# Check if vendor directory exists and set offline flag
ifneq (,$(wildcard ./vendor))
    export CARGO_OFFLINE := --offline
else
    export CARGO_OFFLINE :=
endif

# Load .env file if it exists
ifneq (,$(wildcard ./.env))
    include ./.env
    export
endif

# Default target when just running 'make'
.DEFAULT_GOAL := help

# Export target directory for sharing artifacts between workspace and external test suites
export CARGO_TARGET_DIR := $(CURDIR)/target

PROFILE := gate
WASM :=
DST :=
SERVER :=
ifneq ($(filter-out skip only,$(SERVER)),)
$(error SERVER must be skip or only, got $(SERVER))
endif
ifdef REIFYDB_TEST_DYLIB
TEST_DYLIB_FLAGS := --target x86_64-unknown-linux-gnu --target-dir $(CURDIR)/target/test-dylib --config $(CURDIR)/.cargo/test-dylib.toml
endif

# Build scripts gate reifydb_assertions on this via rerun-if-env-changed, so an unset value recompiles the whole workspace.
export REIFYDB_ASSERTIONS := 1

# =============================================================================
# Help & Documentation
# =============================================================================

.PHONY: help
help:
	@echo ""
	@echo "  ╔═══════════════════════════════════════════════════════════════╗"
	@echo "  ║                  🚀 ReifyDB Development Commands              ║"
	@echo "  ╚═══════════════════════════════════════════════════════════════╝"
	@echo ""
	@echo "  📋 Main Targets"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "help" "Show this help message"
	@printf "  %-25s %s\n" "all" "Full CI/CD pipeline (format, check, build, test, push; LANES=1 runs it in one lane)"
	@printf "  %-25s %s\n" "rebase" "Rebase reifydb and test siblings, clone missing ones"
	@echo ""
	@echo "  🧪 Testing"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "test-dev" "Fast development tests (db + embedded_blocking only)"
	@printf "  %-25s %s\n" "test" "Full test suite (db + all test-suites + test clients), without test-wasm, test-dst and test-server"
	@printf "  %-25s %s\n" "test-all" "Every test here, slow ones included, then test-all in every sibling repo, in one lane"
	@printf "  %-25s %s\n" "test-full" "Same as 'make test' plus test-wasm, test-dst and test-server, in one lane"
	@printf "  %-25s %s\n" "test-workspace" "Run only workspace tests (REPEAT=K to repeat K times; SUITE=x to narrow)"
	@printf "  %-25s %s\n" "test-mutant" "Mutate a crate against its own workspace tests (SUITE=x)"
	@printf "  %-25s %s\n" "test-sim" "Run deterministic simulation tests (../testsim)"
	@printf "  %-25s %s\n" "test-chaos" "Run chaos mirror tests in ../testchaos (N= per workload, REPEAT=, SEED=, FILTER=, SUITE=)"
	@printf "  %-25s %s\n" "test-fuzz" "Replay tracked fuzz crash files in ../testfuzz"
	@echo ""
	@echo "  📈 Coverage"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "coverage-install" "Install cargo-llvm-cov and llvm-tools-preview (one-time)"
	@printf "  %-25s %s\n" "coverage" "Coverage for normal tests (SUITE=)"
	@printf "  %-25s %s\n" "coverage-summary" "Print the per-file coverage table (SUITE= to scope)"
	@printf "  %-25s %s\n" "coverage-open" "Open the HTML coverage report"
	@echo ""
	@echo "  🔧 Test Components"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "test-suite" "Run all test suites (smoke, compatibility, etc.)"
	@printf "  %-25s %s\n" "test-suite-dev" "Run fast development tests for all test suites"
	@printf "  %-25s %s\n" "test-crate" "Run the crate mirror tests (../testcrate; REPEAT=K to repeat K times)"
	@printf "  %-25s %s\n" "test-crate-dev" "Run fast crate mirror tests, loom excluded"
	@printf "  %-25s %s\n" "test-loom" "Run crate mirror loom tests (part of all)"
	@printf "  %-25s %s\n" "test-slow" "Run only the slow tests of reifydb and the sibling repos, which test skips"
	@printf "  %-25s %s\n" "test-regression" "Run the fixed bug regression tests (../testregression)"
	@printf "  %-25s %s\n" "test-query" "Run the query layout tests (../testquery; MATRIX=full, FILTER=, CONFIG=)"
	@printf "  %-25s %s\n" "test-query-dev" "Run fast query layout tests (MATRIX=dev)"
	@printf "  %-25s %s\n" "test-graphql" "Run the GraphQL tests (../testgraphql; FILTER=)"
	@printf "  %-25s %s\n" "test-reference" "Run the reference conformance suites (../testreference)"
	@printf "  %-25s %s\n" "test-reference-dev" "Run fast reference conformance tests"
	@printf "  %-25s %s\n" "test-pkg-rust" "Run test packages (rust)"
	@printf "  %-25s %s\n" "test-pkg-typescript" "Run test packages (typescript)"
	@printf "  %-25s %s\n" "test-dst" "Run only the tests built with REIFYDB_DST=1 in the sibling repos, which test skips"
	@printf "  %-25s %s\n" "test-server" "Run only the server tests over http, websocket or grpc that test skips; test keeps the graphql ones"
	@printf "  %-25s %s\n" "test-wasm" "Run only the wasm builds and tests of reifydb and the sibling repos, which test skips"
	@printf "  %-25s %s\n" "test-wasm-node" "Run reifydb-webassembly tests in Node.js (requires wasm-pack)"
	@printf "  %-25s %s\n" "test-projects" "Run 'make test' in every pkg/projects/* directory"
	@printf "  %-25s %s\n" "test-examples" "Build and run all examples"
	@printf "  %-25s %s\n" "test-external" "Run external SLT regression tests"
	@echo ""
	@echo "  🏎️  Benchmarking"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "bench" "Run all performance benchmarks"
	@printf "  %-25s %s\n" "bench-query" "Query pipeline matrix (transport x identity x scale x threads)"
	@printf "  %-25s %s\n" "bench-query-help" "Document every bench-query variable, with examples"
	@printf "  %-25s %s\n" "bench-txn" "Transaction begin/commit throughput (layout x threads)"
	@printf "  %-25s %s\n" "bench-txn-help" "Document every bench-txn variable, with examples"
	@printf "  %-25s %s\n" "bench-done-until" "Done-until phases (pipeline, burst, wait, mixed poll)"
	@printf "  %-25s %s\n" "bench-done-until-help" "Document every bench-done-until variable, with examples"
	@printf "  %-25s %s\n" "bench-queue" "Queue enqueue/claim/ack loop (mode x transport x workers x partitions)"
	@printf "  %-25s %s\n" "bench-queue-help" "Document every bench-queue variable, with examples"
	@printf "  %-25s %s\n" "bench-report" "List the most recent benchmark result files"
	@echo ""
	@echo "  🏗️  Building"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "build" "Build release version"
	@printf "  %-25s %s\n" "clean" "Clean all reifydb packages"
	@printf "  %-25s %s\n" "sweep" "Delete build artifacts unused for SWEEP_DAYS=1 days"
	@printf "  %-25s %s\n" "sweep-dry" "Show what sweep would delete"
	@printf "  %-25s %s\n" "sweep-install" "Install cargo-sweep (one-time)"
	@printf "  %-25s %s\n" "format" "Format all code with rustfmt ($(FORMAT_TOOLCHAIN))"
	@printf "  %-25s %s\n" "format-check" "Format code and fail if files changed"
	@printf "  %-25s %s\n" "generate-test-dylib" "Wire new test roots to the shared test library, here and in the sibling repos"
	@printf "  %-25s %s\n" "build-wasm" "Build WebAssembly packages (requires wasm-pack)"
	@echo ""
	@echo "  📦 Release Management"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "show-version" "Display current version"
	@printf "  %-25s %s\n" "release" "Release with auto-increment patch version"
	@printf "  %-25s %s\n" "release VERSION=x.y.z" "Release specific version"
	@printf "  %-25s %s\n" "release-patch" "Quick patch release"
	@printf "  %-25s %s\n" "release-minor" "Quick minor release"
	@printf "  %-25s %s\n" "release-major" "Quick major release"
	@printf "  %-25s %s\n" "release-dry-run" "Preview release without executing"
	@printf "  %-25s %s\n" "help-release" "Show detailed release help"
	@echo ""
	@echo "  📊 Code Quality"
	@echo "  ───────────────────────────────────────────────────────────────"
	@printf "  %-25s %s\n" "check-code-quality" "Validate code quality standards"
	@printf "  %-25s %s\n" "check-dst-lint" "Clippy disallowed methods on libs and bins under dst"
	@printf "  %-25s %s\n" "tidy" "List every style guide violation tidy finds"
	@printf "  %-25s %s\n" "tidy-changed" "Same, only for files changed since the last push"
	@printf "  %-25s %s\n" "check-value-no-features" "Check reifydb-value tests compile with no features"
	@printf "  %-25s %s\n" "check-guest-sdk" "Check reifydb-sdk and the reifydb guest feature build for a wasm guest and pull no host crate"
	@printf "  %-25s %s\n" "check" "Cargo check all features, all targets, plus siblings"
	@printf "  %-25s %s\n" "check-workspace" "Check for uncommitted changes"
	@printf "  %-25s %s\n" "precheck" "Format, lint, and uncommitted checks (no build/test)"
	@printf "  %-25s %s\n" "precheck-all" "Run precheck here and in every test sibling"
	@printf "  %-25s %s\n" "push" "Push changes to git (after check-workspace)"
	@echo ""
	@echo "  💡 Quick Start"
	@echo "  ───────────────────────────────────────────────────────────────"
	@echo "  make test-dev      # Fast feedback during development"
	@echo "  make test          # Full test before committing"
	@echo "  make release       # Release a new version"
	@echo ""

# =============================================================================
# Main Pipeline Targets
# =============================================================================

LANES ?= 2

.PHONY: all
ifeq ($(LANES),1)
all: pull-siblings precheck precheck-all build test-full-local test-loom test-server test-slow all-siblings push
else ifeq ($(LANES),2)
all: pull-siblings format-check check-workspace check-code-quality precheck-all build
	@./scripts/run-lanes.sh $(MAKE) lane-one lane-two
	@$(MAKE) --no-print-directory test-server
	@$(MAKE) --no-print-directory test-slow
	@$(MAKE) --no-print-directory sweep-auto
	@$(MAKE) --no-print-directory push-siblings
	@$(MAKE) --no-print-directory push
else
$(error LANES must be 1 or 2, got $(LANES))
endif

.PHONY: lane-one
lane-one: test-workspace test-pkg-rust test-external test-loom test-siblings

.PHONY: lane-two
lane-two: test-fuzz test-pkg-typescript-run test-projects test-examples

.PHONY: test-siblings
test-siblings:
	cd $(TEST_SUITE_DIR) && $(MAKE) test-from-parent
	cd $(TEST_CRATE_DIR) && $(MAKE) test-from-parent
	cd $(TEST_CHAOS_DIR) && $(MAKE) test-from-parent
	cd $(TEST_QUERY_DIR) && $(MAKE) test-from-parent
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) test-from-parent
	cd $(TEST_SIM_DIR) && $(MAKE) test-from-parent
	cd $(TEST_REGRESSION_DIR) && $(MAKE) test-from-parent

.PHONY: push-siblings
push-siblings:
	cd $(TEST_SUITE_DIR) && $(MAKE) push
	cd $(TEST_CRATE_DIR) && $(MAKE) push
	cd $(TEST_CHAOS_DIR) && $(MAKE) push
	cd $(TEST_QUERY_DIR) && $(MAKE) push
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) push
	cd $(TEST_SIM_DIR) && $(MAKE) push
	cd $(TEST_REGRESSION_DIR) && $(MAKE) push
	cd $(TEST_FUZZ_DIR) && $(MAKE) push

.PHONY: precheck
precheck: format-check check-code-quality check-workspace

.PHONY: precheck-all
precheck-all:
	@./scripts/run-parallel.sh \
		"$(MAKE) -C $(TEST_SUITE_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_CRATE_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_CHAOS_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_QUERY_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_GRAPHQL_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_SIM_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_REGRESSION_DIR) precheck-from-parent" \
		"$(MAKE) -C $(TEST_FUZZ_DIR) precheck-from-parent"

.PHONY: pull-siblings
pull-siblings:
	@./scripts/pull-siblings.sh $(TEST_SUITE_DIR) $(TEST_CRATE_DIR) $(TEST_CHAOS_DIR) $(TEST_QUERY_DIR) $(TEST_GRAPHQL_DIR) $(TEST_SIM_DIR) $(TEST_REGRESSION_DIR) $(TEST_FUZZ_DIR)

.PHONY: rebase
rebase:
	@./scripts/pull-siblings.sh . $(TEST_SUITE_DIR) $(TEST_CRATE_DIR) $(TEST_CHAOS_DIR) $(TEST_QUERY_DIR) $(TEST_GRAPHQL_DIR) $(TEST_SIM_DIR) $(TEST_REGRESSION_DIR) $(TEST_FUZZ_DIR)

.PHONY: all-siblings
all-siblings:
	cd $(TEST_SUITE_DIR) && $(MAKE) all-from-parent
	cd $(TEST_CRATE_DIR) && $(MAKE) all-from-parent
	cd $(TEST_CHAOS_DIR) && $(MAKE) all-from-parent
	cd $(TEST_QUERY_DIR) && $(MAKE) all-from-parent
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) all-from-parent
	cd $(TEST_SIM_DIR) && $(MAKE) all-from-parent
	cd $(TEST_REGRESSION_DIR) && $(MAKE) all-from-parent
	cd $(TEST_FUZZ_DIR) && $(MAKE) all-from-parent

.PHONY: tidy
tidy:
	@cargo run -q --release -p tidy || true

.PHONY: tidy-changed
tidy-changed:
	@cargo run -q --release -p tidy -- changed || true

.PHONY: generate-test-dylib
generate-test-dylib:
	@./scripts/generate-test-dylib.py
	@for dir in $(TEST_SUITE_DIR) $(TEST_CRATE_DIR) $(TEST_REGRESSION_DIR) $(TEST_CHAOS_DIR) $(TEST_QUERY_DIR) $(TEST_GRAPHQL_DIR) $(TEST_SIM_DIR); do \
		./scripts/generate-test-dylib.py $$dir || exit 1; \
	done

.PHONY: check-code-quality
check-code-quality:
	@echo "🔍 Checking code quality standards..."
	@./scripts/run-parallel.sh \
		./scripts/check-internal-reexports.sh \
		./scripts/check-toplevel-imports.sh \
		./scripts/check-inline-qualifications.sh \
		./scripts/check-license-headers.sh \
		./scripts/check-section-comments.sh \
		./scripts/check-em-dashes.sh \
		./scripts/check-result-aliases.sh \
		./scripts/check-plan-refs.sh \
		./scripts/check-bin-test-false.sh \
		"./scripts/generate-test-dylib.py --check"
	@cargo run -q --release -p tidy | tail -n 1
	@cargo run -q --release -p tidy -- finished
	@cargo hakari generate --diff
	@cargo hakari manage-deps --dry-run
	@$(MAKE) --no-print-directory check-value-no-features
	@$(MAKE) --no-print-directory check-guest-sdk
	@$(MAKE) --no-print-directory check-wasm-release
	@$(MAKE) --no-print-directory check-dst
	cd $(TEST_SUITE_DIR) && $(MAKE) check-code-quality
	cd $(TEST_CRATE_DIR) && $(MAKE) check-code-quality
	cd $(TEST_REGRESSION_DIR) && $(MAKE) check-code-quality
	cd $(TEST_CHAOS_DIR) && $(MAKE) check-code-quality
	cd $(TEST_QUERY_DIR) && $(MAKE) check-code-quality
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) check-code-quality
	cd $(TEST_SIM_DIR) && $(MAKE) check-code-quality
	cd $(TEST_FUZZ_DIR) && $(MAKE) check-code-quality
#	@MAKEFLAGS= cargo clippy --release --workspace --all-targets -- -D warnings

.PHONY: check-dst-lint
check-dst-lint:
	@MAKEFLAGS= REIFYDB_DST=1 cargo clippy --release --workspace --lib --bins --exclude reifydb-node --exclude reifydb-canvas-bridge --exclude reifydb-uptime-bridge --exclude server --exclude testcontainer --exclude examples --exclude reifydb-canvas-backend --exclude reifydb-uptime-backend -- -A clippy::all -D clippy::disallowed_methods

.PHONY: check-workspace
check-workspace:
	@echo "🔍 Checking repository status..."
	@git update-index -q --refresh
	@if ! git diff-index --quiet HEAD -- . ':!Cargo.lock'; then \
		echo "❌ Error: You have uncommitted changes. Please commit or stash them before pushing."; \
		exit 1; \
	fi
	@echo "📡 Fetching from remote..."
	@git fetch origin --quiet
	@LOCAL=$$(git rev-parse @); \
	REMOTE=$$(git rev-parse @{u} 2>/dev/null || echo ""); \
	BASE=$$(git merge-base @ @{u} 2>/dev/null || echo ""); \
	if [ -n "$$REMOTE" ]; then \
		if [ "$$LOCAL" = "$$BASE" ] && [ "$$LOCAL" != "$$REMOTE" ]; then \
			echo "❌ Error: Your branch is behind the remote. Please pull the latest changes."; \
			echo "   Run: git pull"; \
			exit 1; \
		elif [ "$$LOCAL" != "$$REMOTE" ] && [ "$$REMOTE" != "$$BASE" ]; then \
			echo "❌ Error: Your branch has diverged from the remote. Please reconcile the branches."; \
			echo "   Run: git pull --rebase or git pull --merge"; \
			exit 1; \
		fi; \
	fi
	@echo "✅ Repository check passed."

# Clean target is defined in mk/clean.mk

.PHONY: push
push: check-workspace
	@echo "📤 Pushing changes to git..."
	git push

# =============================================================================
# Testing Targets
# =============================================================================

.PHONY: test test-unlocked test-full test-dev
test:
	@./scripts/run-exclusive.sh $(MAKE) --no-print-directory test-unlocked

ifeq ($(LANES),1)
test-unlocked: sweep-live
	@./scripts/check-leftover-test-databases.sh $(MAKE) --no-print-directory test-full WASM=skip DST=skip SERVER=skip
	@$(MAKE) --no-print-directory sweep-green
else
test-unlocked: sweep-live .WAIT build-workspace
	@./scripts/check-leftover-test-databases.sh ./scripts/run-lanes.sh "$(MAKE) WASM=skip DST=skip SERVER=skip" test-lane-one test-lane-two test-lane-three test-lane-four test-lane-five
	@$(MAKE) --no-print-directory sweep-auto
	@$(MAKE) --no-print-directory sweep-green
	@echo "✅ All tests completed successfully!"
endif

.PHONY: test-all
test-all: test-full-local
	@MAKEFLAGS= cargo nextest run --cargo-profile $(PROFILE) $(WORKSPACE_TEST_SET) --no-fail-fast --status-level fail --final-status-level fail $(CARGO_OFFLINE) --ignore-default-filter -E 'test(/(^|::)slow_tests::/)'
	cd $(TEST_SUITE_DIR) && $(MAKE) test-all
	cd $(TEST_CRATE_DIR) && $(MAKE) test-all
	cd $(TEST_CHAOS_DIR) && $(MAKE) test-all
	cd $(TEST_QUERY_DIR) && $(MAKE) test-all
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) test-all
	cd $(TEST_SIM_DIR) && $(MAKE) test-all
	cd $(TEST_REGRESSION_DIR) && $(MAKE) test-all
	cd $(TEST_FUZZ_DIR) && $(MAKE) test-all

.PHONY: test-lane-one
test-lane-one: test-workspace test-pkg-rust test-examples

.PHONY: test-lane-two
test-lane-two: test-regression test-suite

.PHONY: test-lane-three
test-lane-three: build-pkg-typescript-js
	@./scripts/run-parallel.sh \
		"$(MAKE) --no-print-directory test-pkg-typescript-unit" \
		"$(MAKE) --no-print-directory test-pkg-typescript-integration" \
		"$(MAKE) --no-print-directory build-pkg-typescript-native test-pkg-typescript-native test-projects"
	@$(MAKE) --no-print-directory test-external

.PHONY: test-lane-four
test-lane-four: test-chaos test-fuzz-suites test-crate test-graphql

.PHONY: test-lane-five
test-lane-five: build-crate-guests test-fuzz-replay

test-full: test-workspace $(if $(filter skip,$(DST)),,test-sim) test-pkg-rust test-examples test-suite test-crate test-regression $(if $(filter skip,$(DST)),,test-query) test-graphql test-chaos test-external test-pkg-typescript test-projects test-fuzz
	@echo "✅ All tests completed successfully!"

test-full-local: test-workspace test-pkg-rust test-examples test-external test-pkg-typescript test-projects

test-dev: test-workspace test-sim test-pkg-rust test-examples test-suite-dev test-crate-dev test-regression test-query-dev test-graphql
	@echo "🚀 Development tests completed!"

# Include testing sub-makefiles
include mk/test-workspace.mk
include mk/test-sim.mk
include mk/test-suites.mk
include mk/test-crate.mk
include mk/test-regression.mk
include mk/test-query.mk
include mk/test-graphql.mk
include mk/test-reference.mk
include mk/test-external.mk
include mk/test-pkg-rust.mk
include mk/test-pkg-typescript.mk
include mk/test-wasm.mk
include mk/test-dst.mk
include mk/test-server.mk
include mk/test-projects.mk
include mk/test-examples.mk
include mk/test-chaos.mk
include mk/test-slow.mk
include mk/coverage.mk
include mk/mutants.mk

# Only include benchmark makefile when benchmark targets are being run
ifneq ($(filter bench bench-% ,$(MAKECMDGOALS)),)
include mk/test-bench.mk
endif

include mk/clean.mk
include mk/sweep.mk
include mk/build.mk
include mk/format.mk
include mk/release.mk
include mk/test-fuzz.mk