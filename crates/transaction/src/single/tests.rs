// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	iter,
	ops::Bound,
	slice::from_ref,
	sync::{Arc, Barrier, mpsc},
	thread,
};

use reifydb_core::{interface::catalog::id::buffer::QueueId, key::queue::QueueDeduplicationKey};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_value::{util::cowvec::CowVec, value::duration::Duration};

use super::*;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn make_key(s: &str) -> QueueDeduplicationKey {
	QueueDeduplicationKey::new(QueueId(1), s.as_bytes().iter().map(|b| !b).collect::<Vec<u8>>())
}

fn make_value(s: &str) -> EncodedBytes {
	EncodedBytes(CowVec::new(s.as_bytes().to_vec()))
}

fn create_test_svl() -> SingleTransaction {
	SingleTransaction::testing()
}

#[test]
fn test_allowed_key_query() {
	let svl = create_test_svl();
	let key = make_key("test_key");

	let mut tx = svl.begin_query(&system_ctx(), vec![&key.encode()]).unwrap();

	let result = tx.get(from_ref(&key.encode()));
	assert!(result.is_ok());
}

#[test]
fn test_disallowed_key_query() {
	let svl = create_test_svl();
	let key1 = make_key("allowed");
	let key2 = make_key("disallowed");

	let mut tx = svl.begin_query(&system_ctx(), vec![&key1.encode()]).unwrap();

	assert!(tx.get(from_ref(&key1.encode())).is_ok());

	let result = tx.get(from_ref(&key2.encode()));
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TXN_010");
}

#[test]
#[should_panic(expected = "SVL transactions must declare keys upfront - empty keysets are not allowed")]
fn test_empty_keyset_query_panics() {
	let svl = create_test_svl();

	let _tx = svl.begin_query(&system_ctx(), iter::empty());
}

#[test]
#[should_panic(expected = "SVL transactions must declare keys upfront - empty keysets are not allowed")]
fn test_empty_keyset_command_panics() {
	let svl = create_test_svl();

	let _tx = svl.begin_command(&system_ctx(), iter::empty());
}

#[test]
fn test_allowed_key_command() {
	let svl = create_test_svl();
	let key = make_key("test_key");
	let value = make_value("test_value");

	let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();

	assert!(tx.set(vec![(key.clone(), value.clone())]).is_ok());
	assert!(tx.get(from_ref(&key)).is_ok());
	assert!(tx.commit().is_ok());
}

#[test]
fn test_disallowed_key_command() {
	let svl = create_test_svl();
	let key1 = make_key("allowed");
	let key2 = make_key("disallowed");
	let value = make_value("test_value");

	let mut tx = svl.begin_command(&system_ctx(), vec![&key1.encode()]).unwrap();

	assert!(tx.set(vec![(key1.clone(), value.clone())]).is_ok());

	let result = tx.set(vec![(key2.clone(), value)]);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TXN_010");
}

#[test]
fn test_ranged_command_allows_keys_in_declared_range() {
	let svl = create_test_svl();
	let lock_key = make_key("lock");
	let in_range = make_key("range_b");
	let value = make_value("test_value");

	let range = EncodedKeyRange::new(
		Bound::Included(make_key("range_a").encode()),
		Bound::Excluded(make_key("range_z").encode()),
	);
	let mut tx = svl.begin_command_ranged(&system_ctx(), vec![&lock_key.encode()], vec![range]).unwrap();

	assert!(tx.set(vec![(in_range.clone(), value.clone())]).is_ok());
	assert!(tx.commit().is_ok());

	let mut rx = svl.begin_query(&system_ctx(), vec![&in_range.encode()]).unwrap();
	let row = rx.get(from_ref(&in_range.encode())).unwrap().remove(0).unwrap();
	assert_eq!(row.bytes, value);
}

#[test]
fn test_ranged_command_rejects_keys_outside_range_and_lock_set() {
	let svl = create_test_svl();
	let lock_key = make_key("lock");
	let outside = make_key("zzz_outside");
	let value = make_value("test_value");

	let range = EncodedKeyRange::new(
		Bound::Included(make_key("range_a").encode()),
		Bound::Excluded(make_key("range_z").encode()),
	);
	let mut tx = svl.begin_command_ranged(&system_ctx(), vec![&lock_key.encode()], vec![range]).unwrap();

	let result = tx.set(vec![(outside.clone(), value)]);
	assert!(result.is_err());
	let err = result.unwrap_err();
	assert_eq!(err.0.code, "TXN_010");
}

#[test]
fn test_ranged_command_still_allows_exact_lock_keys() {
	let svl = create_test_svl();
	let lock_key = make_key("lock");
	let value = make_value("test_value");

	let range = EncodedKeyRange::new(
		Bound::Included(make_key("range_a").encode()),
		Bound::Excluded(make_key("range_z").encode()),
	);
	let mut tx = svl.begin_command_ranged(&system_ctx(), vec![&lock_key.encode()], vec![range]).unwrap();

	assert!(tx.set(vec![(lock_key.clone(), value)]).is_ok());
	assert!(tx.commit().is_ok());
}

#[test]
fn test_command_commit_with_valid_keys() {
	let svl = create_test_svl();
	let key1 = make_key("key1");
	let key2 = make_key("key2");
	let value1 = make_value("value1");
	let value2 = make_value("value2");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key1.encode(), &key2.encode()]).unwrap();
		tx.set(vec![(key1.clone(), value1.clone())]).unwrap();
		tx.set(vec![(key2.clone(), value2.clone())]).unwrap();
		tx.commit().unwrap();
	}

	{
		let mut tx = svl.begin_query(&system_ctx(), vec![&key1.encode(), &key2.encode()]).unwrap();
		let result1 = tx.get(from_ref(&key1.encode())).unwrap().remove(0);
		let result2 = tx.get(from_ref(&key2.encode())).unwrap().remove(0);
		assert!(result1.is_some());
		assert!(result2.is_some());
		assert_eq!(result1.unwrap().bytes, value1);
		assert_eq!(result2.unwrap().bytes, value2);
	}
}

#[test]
fn a_key_declared_twice_neither_deadlocks_a_command_nor_a_query() {
	let svl = Arc::new(create_test_svl());
	let key = make_key("twice");
	let (done, finished) = mpsc::channel();
	let worker = Arc::clone(&svl);
	let declared = key.clone();
	thread::spawn(move || {
		let encoded = declared.encode();
		{
			let mut tx = worker.begin_command(&system_ctx(), vec![&encoded, &encoded]).unwrap();
			tx.set(vec![(declared.clone(), make_value("once"))]).unwrap();
			tx.commit().unwrap();
		}
		let mut tx = worker.begin_query(&system_ctx(), vec![&encoded, &encoded]).unwrap();
		done.send(tx.get(from_ref(&encoded)).unwrap().pop().flatten().map(|row| row.bytes)).unwrap();
	});

	let read = finished
		.recv_timeout(Duration::from_seconds(5).unwrap().to_std())
		.expect("a command or query that declares one key twice never finished");
	assert_eq!(read, Some(make_value("once")), "the commit behind the repeated key must land exactly once");
}

#[test]
fn test_rollback_with_scoped_keys() {
	let svl = create_test_svl();
	let key = make_key("test_key");
	let value = make_value("test_value");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), value)]).unwrap();
		tx.rollback().unwrap();
	}

	{
		let mut tx = svl.begin_query(&system_ctx(), vec![&key.encode()]).unwrap();
		let result = tx.get(from_ref(&key.encode())).unwrap().remove(0);
		assert!(result.is_none());
	}
}

#[test]
fn test_concurrent_reads() {
	let svl = Arc::new(create_test_svl());
	let key = make_key("shared_key");
	let value = make_value("shared_value");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), value.clone())]).unwrap();
		tx.commit().unwrap();
	}

	let mut handles = vec![];
	for _ in 0..5 {
		let svl_clone = Arc::clone(&svl);
		let key_clone = key.clone();
		let value_clone = value.clone();

		let handle = thread::spawn(move || {
			let mut tx = svl_clone.begin_query(&system_ctx(), vec![&key_clone.encode()]).unwrap();
			let result = tx.get(from_ref(&key_clone.encode())).unwrap().remove(0);
			assert!(result.is_some());
			assert_eq!(result.unwrap().bytes, value_clone);
		});
		handles.push(handle);
	}

	for handle in handles {
		handle.join().unwrap();
	}
}

#[test]
fn test_concurrent_writers_disjoint_keys() {
	let svl = Arc::new(create_test_svl());

	let mut handles = vec![];
	for i in 0..5 {
		let svl_clone = Arc::clone(&svl);
		let key = make_key(&format!("key_{}", i));
		let value = make_value(&format!("value_{}", i));

		let handle = thread::spawn(move || {
			let mut tx = svl_clone.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
			tx.set(vec![(key.clone(), value)]).unwrap();
			tx.commit().unwrap();
		});
		handles.push(handle);
	}

	for handle in handles {
		handle.join().unwrap();
	}

	for i in 0..5 {
		let key = make_key(&format!("key_{}", i));
		let expected_value = make_value(&format!("value_{}", i));

		let mut tx = svl.begin_query(&system_ctx(), vec![&key.encode()]).unwrap();
		let result = tx.get(from_ref(&key.encode())).unwrap().remove(0);
		assert!(result.is_some());
		assert_eq!(result.unwrap().bytes, expected_value);
	}
}

#[test]
fn test_concurrent_readers_and_writer() {
	let svl = Arc::new(create_test_svl());
	let key1 = make_key("key1");
	let key2 = make_key("key2");
	let value1 = make_value("value1");
	let value2 = make_value("value2");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key1.encode(), &key2.encode()]).unwrap();
		tx.set(vec![(key1.clone(), value1.clone())]).unwrap();
		tx.set(vec![(key2.clone(), value2.clone())]).unwrap();
		tx.commit().unwrap();
	}

	let mut handles = vec![];
	for _ in 0..3 {
		let svl_clone = Arc::clone(&svl);
		let key_clone = key1.clone();
		let value_clone = value1.clone();

		let handle = thread::spawn(move || {
			let mut tx = svl_clone.begin_query(&system_ctx(), vec![&key_clone.encode()]).unwrap();
			let result = tx.get(from_ref(&key_clone.encode())).unwrap().remove(0);
			assert!(result.is_some());
			assert_eq!(result.unwrap().bytes, value_clone);
		});
		handles.push(handle);
	}

	let svl_clone = Arc::clone(&svl);
	let new_value = make_value("new_value2");
	let handle = thread::spawn(move || {
		let mut tx = svl_clone.begin_command(&system_ctx(), vec![&key2.encode()]).unwrap();
		tx.set(vec![(key2.clone(), new_value)]).unwrap();
		tx.commit().unwrap();
	});
	handles.push(handle);

	for handle in handles {
		handle.join().unwrap();
	}
}

#[test]
fn test_no_panics_with_rwlock() {
	let svl = Arc::new(create_test_svl());

	let mut handles = vec![];
	for i in 0..10 {
		let svl_clone = Arc::clone(&svl);
		let key = make_key(&format!("key_{}", i % 3));
		let value = make_value(&format!("value_{}", i));

		let handle = thread::spawn(move || {
			if i % 2 == 0 {
				let mut tx = svl_clone.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
				let _ = tx.set(vec![(key.clone(), value)]);
				let _ = tx.commit();
			} else {
				let mut tx = svl_clone.begin_query(&system_ctx(), vec![&key.encode()]).unwrap();
				let _ = tx.get(from_ref(&key.encode()));
			}
		});
		handles.push(handle);
	}

	for handle in handles {
		handle.join().unwrap();
	}
}

#[test]
fn test_write_blocks_concurrent_write() {
	let svl = Arc::new(create_test_svl());
	let key = make_key("blocking_key");
	let barrier = Arc::new(Barrier::new(2));

	let svl1 = Arc::clone(&svl);
	let key1 = key.clone();
	let barrier1 = Arc::clone(&barrier);
	let handle1 = thread::spawn(move || {
		let mut tx = svl1.begin_command(&system_ctx(), vec![&key1.encode()]).unwrap();
		tx.set(vec![(key1.clone(), make_value("value1"))]).unwrap();

		barrier1.wait();

		thread::sleep(Duration::from_milliseconds(100).unwrap().to_std());

		tx.commit().unwrap();
	});

	let svl2 = Arc::clone(&svl);
	let key2 = key.clone();
	let barrier2 = Arc::clone(&barrier);
	let handle2 = thread::spawn(move || {
		barrier2.wait();

		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());

		let mut tx = svl2.begin_command(&system_ctx(), vec![&key2.encode()]).unwrap();
		tx.set(vec![(key2.clone(), make_value("value2"))]).unwrap();
		tx.commit().unwrap();
	});

	handle1.join().unwrap();
	handle2.join().unwrap();

	let mut tx = svl.begin_query(&system_ctx(), vec![&key.encode()]).unwrap();
	let result = tx.get(from_ref(&key.encode())).unwrap().remove(0);
	assert!(result.is_some());
	assert_eq!(result.unwrap().bytes, make_value("value2"));
}

#[test]
fn test_write_blocks_concurrent_read() {
	let svl = Arc::new(create_test_svl());
	let key = make_key("blocking_key");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), make_value("initial"))]).unwrap();
		tx.commit().unwrap();
	}

	let barrier = Arc::new(Barrier::new(2));

	let svl1 = Arc::clone(&svl);
	let key1 = key.clone();
	let barrier1 = Arc::clone(&barrier);
	let handle1 = thread::spawn(move || {
		let mut tx = svl1.begin_command(&system_ctx(), vec![&key1.encode()]).unwrap();
		tx.set(vec![(key1.clone(), make_value("updated"))]).unwrap();

		barrier1.wait();

		thread::sleep(Duration::from_milliseconds(100).unwrap().to_std());

		tx.commit().unwrap();
	});

	let svl2 = Arc::clone(&svl);
	let key2 = key.clone();
	let barrier2 = Arc::clone(&barrier);
	let handle2 = thread::spawn(move || {
		barrier2.wait();

		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());

		let mut tx = svl2.begin_query(&system_ctx(), vec![&key2.encode()]).unwrap();
		let result = tx.get(from_ref(&key2.encode())).unwrap().remove(0);

		assert!(result.is_some());
		assert_eq!(result.unwrap().bytes, make_value("updated"));
	});

	handle1.join().unwrap();
	handle2.join().unwrap();
}

#[test]
fn test_concurrent_reads_allowed() {
	let svl = Arc::new(create_test_svl());
	let key = make_key("shared_read_key");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), make_value("shared"))]).unwrap();
		tx.commit().unwrap();
	}

	let barrier = Arc::new(Barrier::new(3));
	let mut handles = vec![];

	for _ in 0..3 {
		let svl_clone = Arc::clone(&svl);
		let key_clone = key.clone();
		let barrier_clone = Arc::clone(&barrier);

		let handle = thread::spawn(move || {
			let mut tx = svl_clone.begin_query(&system_ctx(), vec![&key_clone.encode()]).unwrap();

			barrier_clone.wait();

			let result = tx.get(from_ref(&key_clone.encode())).unwrap().remove(0);
			assert!(result.is_some());
			assert_eq!(result.unwrap().bytes, make_value("shared"));

			thread::sleep(Duration::from_milliseconds(50).unwrap().to_std());
		});
		handles.push(handle);
	}

	for handle in handles {
		handle.join().unwrap();
	}
}

#[test]
fn test_overlapping_keys_different_order() {
	let svl = Arc::new(create_test_svl());
	let key1 = make_key("deadlock_key1");
	let key2 = make_key("deadlock_key2");
	let barrier = Arc::new(Barrier::new(2));

	let svl1 = Arc::clone(&svl);
	let key1_clone = key1.clone();
	let key2_clone = key2.clone();
	let barrier1 = Arc::clone(&barrier);
	let handle1 = thread::spawn(move || {
		barrier1.wait();
		let mut tx =
			svl1.begin_command(&system_ctx(), vec![&key1_clone.encode(), &key2_clone.encode()]).unwrap();
		tx.set(vec![(key1_clone.clone(), make_value("from_thread1"))]).unwrap();
		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());
		tx.commit().unwrap();
	});

	let svl2 = Arc::clone(&svl);
	let key1_clone2 = key1.clone();
	let key2_clone2 = key2.clone();
	let barrier2 = Arc::clone(&barrier);
	let handle2 = thread::spawn(move || {
		barrier2.wait();
		let mut tx =
			svl2.begin_command(&system_ctx(), vec![&key2_clone2.encode(), &key1_clone2.encode()]).unwrap();
		tx.set(vec![(key2_clone2.clone(), make_value("from_thread2"))]).unwrap();
		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());
		tx.commit().unwrap();
	});

	handle1.join().unwrap();
	handle2.join().unwrap();

	let mut tx = svl.begin_query(&system_ctx(), vec![&key1.encode(), &key2.encode()]).unwrap();
	let result1 = tx.get(from_ref(&key1.encode())).unwrap().remove(0);
	let result2 = tx.get(from_ref(&key2.encode())).unwrap().remove(0);
	assert!(result1.is_some());
	assert!(result2.is_some());
}

#[test]
fn test_circular_dependency_three_transactions() {
	let svl = Arc::new(create_test_svl());
	let key1 = make_key("circular_key1");
	let key2 = make_key("circular_key2");
	let key3 = make_key("circular_key3");
	let barrier = Arc::new(Barrier::new(3));

	let svl1 = Arc::clone(&svl);
	let k1_1 = key1.clone();
	let k2_1 = key2.clone();
	let barrier1 = Arc::clone(&barrier);
	let handle1 = thread::spawn(move || {
		barrier1.wait();
		let mut tx = svl1.begin_command(&system_ctx(), vec![&k1_1.encode(), &k2_1.encode()]).unwrap();
		tx.set(vec![(k1_1.clone(), make_value("t1"))]).unwrap();
		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());
		tx.commit().unwrap();
	});

	let svl2 = Arc::clone(&svl);
	let k2_2 = key2.clone();
	let k3_2 = key3.clone();
	let barrier2 = Arc::clone(&barrier);
	let handle2 = thread::spawn(move || {
		barrier2.wait();
		let mut tx = svl2.begin_command(&system_ctx(), vec![&k2_2.encode(), &k3_2.encode()]).unwrap();
		tx.set(vec![(k2_2.clone(), make_value("t2"))]).unwrap();
		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());
		tx.commit().unwrap();
	});

	let svl3 = Arc::clone(&svl);
	let barrier3 = Arc::clone(&barrier);
	let handle3 = thread::spawn(move || {
		barrier3.wait();
		let mut tx = svl3.begin_command(&system_ctx(), vec![&key3.encode(), &key1.encode()]).unwrap();
		tx.set(vec![(key3.clone(), make_value("t3"))]).unwrap();
		thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());
		tx.commit().unwrap();
	});

	handle1.join().unwrap();
	handle2.join().unwrap();
	handle3.join().unwrap();
}

#[test]
fn test_locks_released_on_drop() {
	let svl = Arc::new(create_test_svl());
	let key = make_key("drop_test_key");

	let svl1 = Arc::clone(&svl);
	let key_clone = key.clone();
	let handle1 = thread::spawn(move || {
		let mut tx = svl1.begin_command(&system_ctx(), vec![&key_clone.encode()]).unwrap();
		tx.set(vec![(key_clone.clone(), make_value("dropped"))]).unwrap();
	});

	handle1.join().unwrap();

	thread::sleep(Duration::from_milliseconds(10).unwrap().to_std());

	let svl2 = Arc::clone(&svl);
	let key_clone2 = key.clone();
	let handle2 = thread::spawn(move || {
		let mut tx = svl2.begin_command(&system_ctx(), vec![&key_clone2.encode()]).unwrap();
		tx.set(vec![(key_clone2.clone(), make_value("success"))]).unwrap();
		tx.commit().unwrap();
	});

	handle2.join().unwrap();

	let mut tx = svl.begin_query(&system_ctx(), vec![&key.encode()]).unwrap();
	let result = tx.get(from_ref(&key.encode())).unwrap().remove(0);
	assert!(result.is_some());
	assert_eq!(result.unwrap().bytes, make_value("success"));
}

#[test]
fn a_durable_commit_leaves_the_commit_log_durable_through_its_record() {
	let svl = create_test_svl();
	let key = make_key("durable");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), make_value("plain"))]).unwrap();
		tx.commit().unwrap();
	}
	assert_eq!(svl.inner.wal.durable(), None);

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), make_value("durable"))]).unwrap();
		tx.commit_durable().unwrap();
	}
	assert!(svl.inner.wal.durable().is_some(), "a durable commit must move the durable mark");
}
