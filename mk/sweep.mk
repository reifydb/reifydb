# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

SWEEP_DAYS ?= 1
SWEEP_DIRS := $(CARGO_TARGET_DIR)
SWEEP_FLAGS :=
SWEEP_PRUNE := -exec rm -rf {} +
SWEEP_SESSIONS := rm -rf

.PHONY: sweep sweep-dry sweep-auto sweep-install

sweep-install:
	@echo "📦 Installing cargo-sweep..."
	@cd $(HOME) && cargo install cargo-sweep --locked

# cargo-sweep never touches incremental/, so those caches are pruned here against the same cutoff.
sweep:
	@cargo sweep --help >/dev/null 2>&1 || { echo "cargo-sweep is not installed. Run: make sweep-install"; exit 1; }
	@for dir in $(SWEEP_DIRS); do \
		[ -d "$$dir" ] || continue; \
		CARGO_TARGET_DIR=$$dir cargo sweep $(SWEEP_FLAGS) --time $(SWEEP_DAYS) $(CURDIR) || exit 1; \
		for inc in "$$dir"/*/incremental; do \
			[ -d "$$inc" ] || continue; \
			find "$$inc" -mindepth 1 -maxdepth 1 -type d -mmin +$$(( $(SWEEP_DAYS) * 1440 )) $(SWEEP_PRUNE); \
		done; \
		find "$$dir" -type d -path '*/incremental/*/s-*' -prune ! -name '*-working' -print \
			| LC_ALL=C sort -r \
			| awk '{ crate = $$0; sub("/[^/]*$$", "", crate); if (seen[crate]++) print }' \
			| xargs -r -d '\n' $(SWEEP_SESSIONS); \
	done

sweep-dry: SWEEP_FLAGS := --dry-run
sweep-dry: SWEEP_PRUNE := -exec du -sh {} +
sweep-dry: SWEEP_SESSIONS := du -shc
sweep-dry: sweep

sweep-auto:
	@if [ -n "$(SWEEP_SKIP)" ]; then exit 0; fi; \
	if ! cargo sweep --help >/dev/null 2>&1; then \
		echo "⏭️  Skipping sweep (cargo-sweep not installed; run: make sweep-install)"; \
		exit 0; \
	fi; \
	$(MAKE) --no-print-directory sweep
