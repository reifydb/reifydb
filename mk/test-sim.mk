# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 ReifyDB

# =============================================================================
# DST (Deterministic Simulation Testing)
# =============================================================================

.PHONY: test-sim
test-sim:
	cd $(TEST_SIM_DIR) && $(MAKE) test
	@$(MAKE) --no-print-directory sweep-auto
