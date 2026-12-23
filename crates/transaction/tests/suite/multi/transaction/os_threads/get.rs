// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};

use crate::{as_key, as_values, multi::transaction::test_multi};

const N: u64 = 100;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

#[test]
fn test_read_after_write() {
	let engine = test_multi();

	let handles = (0..N)
		.map(|i| {
			let db = engine.clone();
			std::thread::spawn(move || {
				let k = as_key!(i);
				let v = as_values!(i);

				let mut txn = db.begin_command(db.generate_transaction_id()).unwrap();
				txn.set(vec![(k.clone(), v.clone())]).unwrap();
				txn.commit().unwrap();

				let txn = db.begin_query(db.generate_transaction_id()).unwrap();
				let sv = txn.get(&system_ctx(), &[k.clone()]).unwrap().pop().flatten().unwrap();
				assert_eq!(*sv.bytes(), v);
			})
		})
		.collect::<Vec<_>>();

	for handle in handles {
		handle.join().unwrap();
	}
}
