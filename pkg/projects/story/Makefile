# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

STORY_DATA ?= $(HOME)/Temp/story/out-b

.PHONY: help install dev build typecheck test

help:
	@echo "Targets:"
	@echo "  make install     Install web dependencies (pnpm, frozen lockfile)."
	@echo "  make dev         Start the web dev server; data from STORY_DATA ($(STORY_DATA))."
	@echo "  make build       Typecheck and build web/dist."
	@echo "  make typecheck   Typecheck the web sources."

install:
	cd web && pnpm install --frozen-lockfile

dev:
	cd web && STORY_DATA=$(STORY_DATA) pnpm dev

build:
	cd web && pnpm build

typecheck:
	cd web && pnpm typecheck

test:
	cd web && pnpm install --frozen-lockfile && pnpm typecheck
