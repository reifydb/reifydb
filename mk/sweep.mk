# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

SWEEP_DAYS ?= 1
SWEEP_DIRS := $(CARGO_TARGET_DIR)
SWEEP_FLAGS :=
SWEEP_PRUNE := -exec rm -rf {} +
SWEEP_SESSIONS := rm -rf
SWEEP_START := $(CARGO_TARGET_DIR)/.sweep-start
SWEEP_GREEN := $(CARGO_TARGET_DIR)/.sweep-green

.PHONY: sweep sweep-dry sweep-auto sweep-install sweep-live sweep-green

sweep-install:
	@echo "📦 Installing cargo-sweep..."
	@cd $(HOME) && cargo install cargo-sweep --locked

# cargo-sweep never touches incremental/, so those caches are pruned here against the same cutoff.
sweep:
	@cargo sweep --help >/dev/null 2>&1 || { echo "cargo-sweep is not installed. Run: make sweep-install"; exit 1; }
	@for dir in $(SWEEP_DIRS); do \
		[ -d "$$dir" ] || continue; \
		if [ ! -f "$(SWEEP_START)" ]; then \
			CARGO_TARGET_DIR=$$dir cargo sweep $(SWEEP_FLAGS) --time $(SWEEP_DAYS) $(CURDIR) || exit 1; \
		fi; \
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

sweep-live:
	@if [ -n "$(SWEEP_SKIP)" ]; then exit 0; fi; \
	if ! cargo sweep --help >/dev/null 2>&1; then \
		echo "⏭️  Skipping sweep (cargo-sweep not installed; run: make sweep-install)"; \
		exit 0; \
	fi; \
	[ -d "$(CARGO_TARGET_DIR)" ] || exit 0; \
	if [ -f "$(SWEEP_GREEN)" ] && [ -f "$(SWEEP_START)" ]; then \
		find "$(CARGO_TARGET_DIR)" -type f -path '*/.fingerprint/*' -newer "$(SWEEP_START)" -exec touch -a {} + || { echo "❌ The build folder changed during the sweep. Is another build writing into $(CARGO_TARGET_DIR)?"; exit 1; }; \
		cargo sweep --time 1 $(CURDIR) || exit 1; \
	fi; \
	rm -f "$(SWEEP_GREEN)" || exit 1; \
	find "$(CARGO_TARGET_DIR)" -type f -path '*/.fingerprint/*' -exec touch -a -d '2000-01-01' {} + || { echo "❌ The build folder changed during the sweep. Is another build writing into $(CARGO_TARGET_DIR)?"; exit 1; }; \
	touch "$(SWEEP_START)"

sweep-green:
	@if [ -f "$(SWEEP_START)" ]; then touch "$(SWEEP_GREEN)"; fi
