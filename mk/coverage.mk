# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# Coverage (requires cargo-llvm-cov + llvm-tools-preview)
# =============================================================================
#
#   make coverage-install                                    # one-time bootstrap
#   make coverage                                            # whole workspace
#   make coverage SUITE=store-multi                          # one crate
#   make coverage-summary SUITE=store-multi
#   make coverage-open
#
# SUITE scopes the report. Running the tests of one crate leaves
# most of the workspace untouched, and those unhit crates would otherwise drown
# the numbers for the crate under test, so every crate outside the selection is
# filtered out of the report. The filter is built as the complement of the
# selection because llvm-cov only takes an ignore pattern and Rust's regex crate
# has no lookahead, so "keep only these" cannot be written directly.
#
# A SUITE with no matching directory under crates/ is a hard error, because a
# silently unmatched name filters out every real crate and reports nothing.
#
# `coverage` without SUITE covers the workspace.
#
# Every llvm-cov invocation carries COVERAGE_PROFILE. The report step looks for
# object files under the profile it is given, so a summary that omits the flag
# the run used searches the wrong directory and finds nothing.
#
# coverage-install runs cargo from outside the repo. .cargo/config.toml replaces
# crates-io with the local vendor directory and forces offline, so an install run
# from here can only resolve crates that are already vendored and fails.
#
# Instrumented builds land in their own target directory, so running coverage
# never invalidates the normal build cache.

COVERAGE_PROFILE := --release
COVERAGE_HTML := target/llvm-cov/html/index.html

COVERAGE_EMPTY :=
COVERAGE_SPACE := $(COVERAGE_EMPTY) $(COVERAGE_EMPTY)
COVERAGE_ALL_DIRS := $(notdir $(patsubst %/,%,$(dir $(wildcard crates/*/Cargo.toml))))

COV_PKGS = $(if $(SUITE),reifydb-$(SUITE),)
COV_SELECT = $(if $(COV_PKGS),$(foreach p,$(COV_PKGS),-p $(p)),--workspace)

COVERAGE_KEEP_DIRS = $(patsubst reifydb-%,%,$(COV_PKGS))
COVERAGE_DROP_DIRS = $(filter-out $(COVERAGE_KEEP_DIRS),$(COVERAGE_ALL_DIRS))
COVERAGE_DROP_RE = $(if $(COVERAGE_KEEP_DIRS),|crates/($(subst $(COVERAGE_SPACE),|,$(strip $(COVERAGE_DROP_DIRS))))/,)
COVERAGE_IGNORE = --ignore-filename-regex '(^|/)(tests|benches|examples)/|/vendor/|/\.cargo/registry/$(COVERAGE_DROP_RE)'

ifneq ($(filter coverage coverage-summary,$(MAKECMDGOALS)),)
COVERAGE_UNKNOWN := $(filter-out $(COVERAGE_ALL_DIRS),$(SUITE))
ifneq ($(strip $(COVERAGE_UNKNOWN)),)
$(error no crates/ directory for coverage suite: $(COVERAGE_UNKNOWN))
endif
endif

.PHONY: coverage-install
coverage-install:
	@echo "📈 Installing coverage tooling"
	rustup component add llvm-tools-preview
	cd $(HOME) && cargo install cargo-llvm-cov --locked

.PHONY: coverage
coverage:
	@echo "📈 Coverage: $(if $(COV_PKGS),$(COV_PKGS),workspace)"
	cargo llvm-cov clean --workspace
	cargo llvm-cov nextest $(COVERAGE_PROFILE) $(COV_SELECT) $(COVERAGE_IGNORE) \
		--no-fail-fast --html $(CARGO_OFFLINE)
	@echo "   report: $(COVERAGE_HTML)"

.PHONY: coverage-summary
coverage-summary:
	@cargo llvm-cov report $(COVERAGE_PROFILE) --summary-only $(COVERAGE_IGNORE)

.PHONY: coverage-open
coverage-open:
	@xdg-open $(COVERAGE_HTML) 2>/dev/null || echo "open $(COVERAGE_HTML)"
