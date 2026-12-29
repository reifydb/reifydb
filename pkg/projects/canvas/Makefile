# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

PKG := reifydb-canvas-backend

.PHONY: help backend backend-memory web test

help:
	@echo "make backend          Start the canvas backend in memory on :8091"
	@echo "make backend-memory   Start the canvas backend in memory on :8091"
	@echo "make web              Start the vite dev server"
	@echo "make test             Test the backend, build the bridge, run all web tests"

ifdef WORKSPACE_TEST_SET
BACKEND_TEST := cargo nextest run --cargo-profile gate $(WORKSPACE_TEST_SET) -E 'package($(PKG))'
BRIDGE_BUILD := cargo build --profile gate -p reifydb-canvas-bridge -p reifydb-uptime-bridge
else
BACKEND_TEST := cargo test --profile gate -p $(PKG)
BRIDGE_BUILD := cargo build --profile gate -p reifydb-canvas-bridge
endif

test:
	$(BACKEND_TEST)
	$(BRIDGE_BUILD)
	cd web && pnpm install --frozen-lockfile && pnpm test

backend:
	cargo run --release -p $(PKG)

backend-memory:
	cargo run --release -p $(PKG)

web:
	cd web && pnpm install && pnpm dev
