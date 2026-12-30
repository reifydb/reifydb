// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb_core::retry::RetryStrategy;
use reifydb_runtime::context::rng::Rng;
use reifydb_transaction_api::error::TransactionError;
use wasm_bindgen_test::*;

#[wasm_bindgen_test]
fn conflict_retry_runs_again_without_aborting_the_module() {
	// wasm32 std sleep is panic("can't sleep") under panic=abort, so a sleeping backoff kills the module.
	let mut attempts = 0;
	let result = RetryStrategy::default().retry(&Rng::seeded(7), "wasm_conflict_retry", || {
		attempts += 1;
		if attempts == 1 {
			Err(TransactionError::Conflict.into())
		} else {
			Ok(attempts)
		}
	});
	assert_eq!(result.expect("the second attempt has no conflict"), 2);
}
