# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-wasm test-wasm-node

test-wasm: build-wasm
	@echo "🧩 Running the wasm tests that test skips..."
	pnpm -C pkg/typescript install
	pnpm -C pkg/typescript -r --filter '@reifydb/wasm...' build
	./scripts/test-pkg-typescript.sh test --filter '@reifydb/wasm'
	pnpm -C pkg/typescript/client exec vitest run --config vitest.unit.config.ts tests/conformance.test.ts
	cd $(TEST_SUITE_DIR) && $(MAKE) test WASM=only
	cd $(TEST_CRATE_DIR) && $(MAKE) test WASM=only
	@$(MAKE) --no-print-directory sweep-auto

test-wasm-node:
	@echo "🧪 Running reifydb-webassembly node tests..."
	@if ! command -v wasm-pack >/dev/null 2>&1; then \
		echo "Error: wasm-pack is not installed."; \
		echo "   Install with: cargo install wasm-pack"; \
		exit 1; \
	fi
	@MAKEFLAGS= wasm-pack test --node pkg/webassembly --profile $(PROFILE) --test retry $(CARGO_OFFLINE)
