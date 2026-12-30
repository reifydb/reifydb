// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread;

use super::*;

#[test]
fn two_threads_interning_the_same_new_value_agree_on_one_id() {
	let store = MockStore::default();
	let registry = registry_on(&store);
	let d = dict(ValueType::Uint64);

	let ids: Vec<u128> = thread::scope(|scope| {
		let handles: Vec<_> = (0..8)
			.map(|_| {
				let registry = registry.clone();
				let d = d.clone();
				scope.spawn(move || {
					registry.intern_batch(&d, &[utf8("wsol")]).unwrap().remove(0).id.to_u128()
				})
			})
			.collect();
		handles.into_iter().map(|h| h.join().unwrap()).collect()
	});

	assert!(ids.iter().all(|id| *id == ids[0]), "all threads must agree on one id, got {ids:?}");
	assert_eq!(store.commit_count(), 1, "exactly one thread may commit the entry");
}
