# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

.PHONY: test-graphql

test-graphql:
	@echo "🕸️ Running GraphQL tests..."
	cd $(TEST_GRAPHQL_DIR) && $(MAKE) test FILTER=$(FILTER)
	@$(MAKE) --no-print-directory sweep-auto
