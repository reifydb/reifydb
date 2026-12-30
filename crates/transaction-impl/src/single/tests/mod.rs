// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter, ops::Bound, slice::from_ref, sync::Arc};

use reifydb_codec::{key::encoded::EncodedKeyRange, row::bytes::EncodedBytes};
use reifydb_model::{interface::catalog::id::buffer::QueueId, key::queue::QueueDeduplicationKey};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_transaction_api::single::SingleTransaction;
use reifydb_value::util::cowvec::CowVec;

use super::*;

mod os_threads;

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
	testing_single_transaction()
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
fn a_durable_commit_leaves_the_commit_log_durable_through_its_record() {
	let svl = create_test_svl();
	let key = make_key("durable");

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), make_value("plain"))]).unwrap();
		tx.commit().unwrap();
	}
	assert_eq!(single_impl_of(&svl).wal.durable(), None);

	{
		let mut tx = svl.begin_command(&system_ctx(), vec![&key.encode()]).unwrap();
		tx.set(vec![(key.clone(), make_value("durable"))]).unwrap();
		tx.commit_durable().unwrap();
	}
	assert!(single_impl_of(&svl).wal.durable().is_some(), "a durable commit must move the durable mark");
}
