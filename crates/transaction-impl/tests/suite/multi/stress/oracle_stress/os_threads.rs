// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use super::*;

#[test]
fn test_oracle_high_concurrency() {
	// Disjoint keys across every thread, so any commit error is a false conflict, not a real one.
	let engine = Arc::new(test_multi());

	let mut handles = vec![];

	for thread_id in 0..NUM_THREADS {
		let engine_clone = engine.clone();
		let handle = std::thread::spawn(move || {
			for i in 0..TXN_PER_THREAD {
				let mut tx =
					engine_clone.begin_command(engine_clone.generate_transaction_id()).unwrap();

				let key = as_key!(format!("t{}_{}", thread_id, i));
				let value = as_values!(format!("v{}_{}", thread_id, i));

				tx.set(vec![(key.clone(), value)]).unwrap();

				match tx.commit() {
					Ok(_) => {}
					Err(e) => panic!("Unexpected error: {:?}", e),
				}
			}
		});
		handles.push(handle);
	}

	for handle in handles {
		handle.join().unwrap();
	}

	let mut final_tx = engine.begin_command(engine.generate_transaction_id()).unwrap();
	let final_key = as_key!("concurrent_test");
	let final_value = as_values!("passed".to_string());
	final_tx.set(vec![(final_key.clone(), final_value)]).unwrap();
	final_tx.commit().unwrap();
}
