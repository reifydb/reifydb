# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# DST (Deterministic Simulation Testing)
# =============================================================================

.PHONY: test-dst
test-dst:
	cd $(TEST_DST_DIR) && $(MAKE) test
	@$(MAKE) --no-print-directory sweep-auto
