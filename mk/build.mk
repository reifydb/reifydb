# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# Build Targets - Build all packages
# =============================================================================

.PHONY: build build-workspace build-pkg-typescript build-pkg-typescript-js build-pkg-typescript-native build-wasm build-wasm-release check check-value-no-features check-guest-sdk

# Main build target - builds everything
build: build-workspace build-wasm build-pkg-typescript
	@echo "✅ All packages built successfully!"

# Build entire Rust workspace (includes crates/, bin/, and pkg/rust/)
build-workspace:
	@echo "🏗️ Building Rust workspace..."
	@if [ -d "vendor" ]; then \
		echo "Using vendored dependencies (offline mode)"; \
	else \
		echo "Using network dependencies"; \
	fi
	@echo "🔍 Checking all-features compile alongside..."
	@MAKEFLAGS= cargo check --profile gate-check --workspace --all-features $(CARGO_OFFLINE) & check=$$!; \
	MAKEFLAGS= cargo build --profile $(PROFILE) --workspace $(CARGO_OFFLINE); build=$$?; \
	wait $$check && exit $$build

check:
	@echo "🔍 Checking all features compile..."
	@MAKEFLAGS= cargo check --profile gate-check --workspace --all-features --all-targets
	cd $(TEST_SUITE_DIR) && $(MAKE) check
	cd $(TEST_CRATE_DIR) && $(MAKE) check
	cd $(TEST_REGRESSION_DIR) && $(MAKE) check
	cd $(TEST_CHAOS_DIR) && $(MAKE) check
	cd $(TEST_QUERY_DIR) && $(MAKE) check
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) check
	cd $(TEST_SIM_DIR) && $(MAKE) check
	cd $(TEST_FUZZ_DIR) && $(MAKE) check

check-value-no-features:
	@echo "Checking reifydb-value tests compile without features..."
	@MAKEFLAGS= cargo check --profile $(PROFILE) -p reifydb-value --tests $(CARGO_OFFLINE)

check-guest-sdk:
	@MAKEFLAGS= ./scripts/check-guest-tree.sh $(CARGO_OFFLINE)
	@echo "Checking reifydb-sdk compiles for a wasm guest..."
	@MAKEFLAGS= cargo check --profile $(PROFILE) --target wasm32-unknown-unknown -p reifydb-sdk $(CARGO_OFFLINE)
	@echo "Checking the guest feature of reifydb compiles for a wasm guest..."
	@MAKEFLAGS= cargo check --profile $(PROFILE) --target wasm32-unknown-unknown -p reifydb --no-default-features --features guest $(CARGO_OFFLINE)

check-wasm-release:
	@echo "Checking reifydb-webassembly compiles for wasm with release lints..."
	@MAKEFLAGS= cargo check --release --target wasm32-unknown-unknown -p reifydb-webassembly $(CARGO_OFFLINE)

DST_EXCLUDES := --exclude reifydb-node --exclude server --exclude testcontainer \
	--exclude examples --exclude reifydb-canvas-backend \
	--exclude reifydb-uptime-backend \
	--exclude reifydb-canvas-bridge --exclude reifydb-uptime-bridge

.PHONY: check-dst
check-dst:
	MAKEFLAGS= REIFYDB_DST=1 cargo check --profile gate-dst --workspace \
		$(DST_EXCLUDES) $(CARGO_OFFLINE)

TYPESCRIPT_JS := --filter '!reifydb' --filter '!@reifydb/wasm' --filter '!@reifydb/reifydb'
TYPESCRIPT_NATIVE := $(if $(filter skip,$(WASM)),,--filter '@reifydb/wasm' )--filter '@reifydb/reifydb'

# Build pkg/typescript packages
build-pkg-typescript: build-pkg-typescript-js build-pkg-typescript-native

build-pkg-typescript-js:
	@echo "🏗️ Building pkg/typescript packages..."
	@set -e; if [ -d "pkg/typescript" ]; then \
		echo "  Installing dependencies..."; \
		pnpm -C pkg/typescript install; \
		echo "  Building TypeScript packages..."; \
		pnpm -C pkg/typescript -r $(TYPESCRIPT_JS) build; \
	fi

build-pkg-typescript-native:
	@set -e; if [ -d "pkg/typescript" ]; then \
		echo "  Building TypeScript packages with a Rust part..."; \
		REIFYDB_NAPI_BUILD_FLAGS="--profile $(PROFILE)" pnpm -C pkg/typescript -r $(TYPESCRIPT_NATIVE) build; \
	fi

# Build with vendored dependencies
build-vendored:
	@echo "🏗️ Building with vendored dependencies..."
	@MAKEFLAGS= cargo build --release --workspace --offline

# Build WebAssembly packages
build-wasm:
	@echo "Building WebAssembly packages..."
	@if ! command -v wasm-pack >/dev/null 2>&1; then \
		echo "Error: wasm-pack is not installed."; \
		echo "   Install with: cargo install wasm-pack"; \
		exit 1; \
	fi
	@./scripts/build-wasm.sh gate

build-wasm-release:
	@echo "Building size-optimized WebAssembly packages..."
	@if ! command -v wasm-pack >/dev/null 2>&1; then \
		echo "Error: wasm-pack is not installed."; \
		echo "   Install with: cargo install wasm-pack"; \
		exit 1; \
	fi
	@./scripts/build-wasm.sh wasm-release

.PHONY: graphiql
graphiql:
	@echo "Building the GraphiQL files..."
	@cd crates/sub-server-graphql/graphiql && npm ci && npm run build && python3 assets.py
