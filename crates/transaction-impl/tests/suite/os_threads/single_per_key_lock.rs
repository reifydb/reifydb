// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	slice::from_ref,
	sync::{Arc, Barrier},
	thread,
};

use reifydb_codec::row::shape::{RowFamily, RowShape};
use reifydb_core::event::EventBus;
use reifydb_model::{interface::catalog::id::buffer::QueueId, key::queue::QueueDeduplicationKey};
use reifydb_runtime::{
	actor::system::ActorSystem,
	context::{RuntimeContext, clock::Clock, transaction::TransactionContext},
	pool::Pools,
};
use reifydb_store_single::SingleStore;
use reifydb_transaction_impl::{single::new_single_transaction, wal::memory_wal};
use reifydb_value::value::value_type::ValueType;

const THREADS: u64 = 8;
const ROUNDS: u64 = 100;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn u64_shape() -> RowShape {
	RowShape::testing(RowFamily::Pod, &[ValueType::Uint64])
}

#[test]
fn concurrent_read_modify_write_on_a_fresh_key_is_serialized() {
	// The single-version path has no conflict detector, so this lock is the only thing keeping the
	// row-number generator from handing two rows the same id and silently overwriting one.
	// Every round uses a fresh key and a barrier so all threads race its very first lock creation,
	// which is where a non-atomic get-then-insert hands each of them a different lock.
	let actor_system = ActorSystem::new(Pools::default(), Clock::testing());
	let spawner = actor_system.spawner();
	let bus = EventBus::new(&spawner);
	let wal = memory_wal(Clock::Real).unwrap();
	let txn = new_single_transaction(SingleStore::testing_memory(), bus, wal, Clock::Real);

	for round in 0..ROUNDS {
		let key = QueueDeduplicationKey::new(
			QueueId(1),
			format!("counter:{round}").bytes().map(|b| !b).collect::<Vec<u8>>(),
		);
		let locked = key.encode();
		let barrier = Arc::new(Barrier::new(THREADS as usize));

		thread::scope(|scope| {
			for _ in 0..THREADS {
				let txn = txn.clone();
				let key = key.clone();
				let locked = locked.clone();
				let barrier = Arc::clone(&barrier);
				scope.spawn(move || {
					let shape = u64_shape();
					barrier.wait();
					txn.with_command(&system_ctx(), [&locked], |tx| {
						let current = match tx.get(from_ref(&key))?.remove(0) {
							Some(existing) => shape.get::<u64>(&existing.bytes, 0),
							None => 0,
						};
						let mut row = shape.allocate_pod();
						shape.set::<u64>(&mut row, 0, current + 1);
						tx.set(vec![(key.clone(), row.freeze())])
					})
					.unwrap();
				});
			}
		});

		let shape = u64_shape();
		let total = txn
			.with_command(&system_ctx(), [&locked], |tx| {
				Ok(shape.get::<u64>(
					&tx.get(from_ref(&key))?
						.remove(0)
						.expect("counter key must exist after the round")
						.bytes,
					0,
				))
			})
			.unwrap();

		assert_eq!(
			total,
			THREADS,
			"round {round}: {THREADS} concurrent increments of a fresh key produced {total}; \
			 {} update(s) lost - the per-key write lock did not serialize them",
			THREADS - total
		);
	}
}
