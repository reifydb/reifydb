# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-wasm-node

test-wasm-node:
	@echo "🧪 Running reifydb-webassembly node tests..."
	@if ! command -v wasm-pack >/dev/null 2>&1; then \
		echo "Error: wasm-pack is not installed."; \
		echo "   Install with: cargo install wasm-pack"; \
		exit 1; \
	fi
	@MAKEFLAGS= wasm-pack test --node pkg/webassembly --profile $(PROFILE) --test retry $(CARGO_OFFLINE)
