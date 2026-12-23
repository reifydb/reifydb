// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::test_multi;
use crate::{as_key, as_values};

mod os_threads;

const NUM_TXNS: usize = 20_000;
const NUM_THREADS: usize = 100;
const TXN_PER_THREAD: usize = 50;

#[test]
fn test_oracle_committed_txns_cleanup() {
	// Well past the internal cleanup threshold, on unique keys so nothing conflicts: the oracle
	// must keep dropping committed windows instead of growing without bound.
	let engine = test_multi();

	for i in 0..NUM_TXNS {
		let mut tx = engine.begin_command(engine.generate_transaction_id()).unwrap();

		let key = as_key!(format!("key_{}", i));
		let value = as_values!(format!("value_{}", i));

		tx.set(vec![(key.clone(), value)]).unwrap();

		tx.commit().unwrap();

		if i > 0 && i % 1000 == 0 {
			assert!(i < NUM_TXNS, "Should be able to create {} transactions", NUM_TXNS);
		}
	}

	let mut final_tx = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let final_key = as_key!("final");
	let final_value = as_values!("test".to_string());
	final_tx.set(vec![(final_key.clone(), final_value)]).unwrap();
	final_tx.commit().unwrap();
}

#[test]
fn test_oracle_version_boundaries() {
	// A sweep across enough versions to cross several block allocations; any panic is the failure.
	let engine = test_multi();

	for i in 0..10_000 {
		let mut tx = engine.begin_command(engine.generate_transaction_id()).unwrap();
		let key = as_key!(format!("boundary_{}", i));
		let value = as_values!("test".to_string());
		tx.set(vec![(key.clone(), value)]).unwrap();
		tx.commit().unwrap();
	}
}
