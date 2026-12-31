# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# TypeScript Package Testing
# =============================================================================

.PHONY: test-pkg-typescript test-pkg-typescript-run test-pkg-typescript-unit test-pkg-typescript-native test-pkg-typescript-integration

# Run TypeScript tests against a testcontainer built from this workspace
test-pkg-typescript: build-workspace $(if $(filter skip,$(WASM)),,build-wasm) build-pkg-typescript test-pkg-typescript-run

test-pkg-typescript-run: test-pkg-typescript-unit test-pkg-typescript-native test-pkg-typescript-integration
	@$(MAKE) --no-print-directory sweep-auto

test-pkg-typescript-unit:
	@echo "🧪 Running TypeScript unit tests..."
	@REIFYDB_TEST_WASM=$(WASM) ./scripts/test-pkg-typescript.sh test $(TYPESCRIPT_JS)

test-pkg-typescript-native:
	@echo "🧪 Running TypeScript tests of the packages with a Rust part..."
	@./scripts/test-pkg-typescript.sh test $(TYPESCRIPT_NATIVE)

test-pkg-typescript-integration:
	@echo "🧪 Running TypeScript integration tests..."
	@./scripts/test-pkg-typescript.sh test:integration

# Alias for backward compatibility
.PHONY: testpkg
testpkg: test-pkg-typescript
