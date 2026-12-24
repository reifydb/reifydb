// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Bound, slice};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::interface::store::WalkStep;
use reifydb_flow::txn::{FlowBatch, FlowGet};
use reifydb_flow_async::transaction::{FlowTransaction, deferred::DeferredTransaction};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		id::{index::IndexId, object::TableId},
		object::ObjectId,
	},
	key::{
		any::TaggedKey,
		bound::{TaggedKeyBound, TaggedKeyBoundRange},
		catalog::index::IndexEntryKey,
	},
	value::index::encoded::EncodedIndexKey,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction::{
	interceptor::interceptors::Interceptors, multi::RangeScope, transaction::admin::AdminTransaction,
};
use reifydb_value::{error::ValueError, util::cowvec::CowVec, value::identity::IdentityId};

use crate::transaction::common::{create_test_transaction, deferred_params};

fn make_key(s: &str) -> EncodedKey {
	make_typed_key(s).encode()
}

fn make_typed_key(s: &str) -> IndexEntryKey {
	// extend_raw appends the tail verbatim, so make_key("test_") really prefixes make_key("test_a").
	IndexEntryKey::new(
		ObjectId::Table(TableId::persistent(1)),
		IndexId::primary(1u64),
		EncodedIndexKey::new(s.as_bytes()),
	)
}

fn key_bound(s: &str) -> TaggedKeyBound {
	TaggedKeyBound::Key(make_typed_key(s).into())
}

fn prefix_range(prefix: &str) -> TaggedKeyBoundRange {
	// The raw tail sorts bytewise, so the prefix ends just before its last byte plus one.
	let mut end = prefix.as_bytes().to_vec();
	*end.last_mut().unwrap() += 1;
	TaggedKeyBoundRange {
		start: Bound::Included(key_bound(prefix)),
		end: Bound::Excluded(TaggedKeyBound::Key(
			IndexEntryKey::new(
				ObjectId::Table(TableId::persistent(1)),
				IndexId::primary(1u64),
				EncodedIndexKey::new(&end),
			)
			.into(),
		)),
	}
}

fn make_value(s: &str) -> EncodedBytes {
	EncodedBytes(CowVec::new(s.as_bytes().to_vec()))
}

fn get_row(parent: &mut AdminTransaction, key: &EncodedKey) -> Option<EncodedBytes> {
	parent.get(&[TaggedKey::decode(key).expect("the test key must decode")])
		.unwrap()
		.pop()
		.flatten()
		.map(|m| m.bytes.clone())
}

#[test]
fn test_get_from_pending() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let key = make_key("key1");
	let value = make_value("value1");

	txn.set(vec![key.clone()], vec![value.clone()]).unwrap();

	let result = txn.get(slice::from_ref(&key)).unwrap().pop().flatten();
	assert_eq!(result, Some(value));
}

#[test]
fn test_get_from_committed() {
	let t = TestEngine::new();

	let key = make_key("key1");
	let value = make_value("value1");

	{
		let mut cmd_txn = t.begin_admin(IdentityId::system()).unwrap();
		cmd_txn.set(vec![(make_typed_key("key1").into(), value.clone())]).unwrap();
		cmd_txn.commit().unwrap();
	}

	let parent = t.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();

	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		t.inner().operator_state(),
		version,
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let result = txn.get(slice::from_ref(&key)).unwrap().pop().flatten();
	assert_eq!(result, Some(value));
}

#[test]
fn test_get_pending_shadows_committed() {
	let (_engine, mut parent, operators) = create_test_transaction();

	let key = make_key("key1");
	parent.set(vec![(make_typed_key("key1").into(), make_value("old"))]).unwrap();
	let version = parent.version();

	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		version,
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let new_value = make_value("new");
	txn.set(vec![key.clone()], vec![new_value.clone()]).unwrap();

	let result = txn.get(slice::from_ref(&key)).unwrap().pop().flatten();
	assert_eq!(result, Some(new_value));
}

#[test]
fn test_get_removed_returns_none() {
	let (_engine, mut parent, operators) = create_test_transaction();

	let key = make_key("key1");
	parent.set(vec![(make_typed_key("key1").into(), make_value("value1"))]).unwrap();
	let version = parent.version();

	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		version,
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	txn.remove(vec![key.clone()]).unwrap();

	let result = txn.get(slice::from_ref(&key)).unwrap().pop().flatten();
	assert_eq!(result, None);
}

#[test]
fn test_get_nonexistent_key() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let result = txn.get(&[make_key("missing")]).unwrap().pop().flatten();
	assert_eq!(result, None);
}

#[test]
fn test_contains_key_pending() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let key = make_key("key1");
	txn.set(vec![key.clone()], vec![make_value("value1")]).unwrap();

	assert!(txn.get(slice::from_ref(&key)).unwrap()[0].is_some());
}

#[test]
fn test_contains_key_committed() {
	let t = TestEngine::new();

	let key = make_key("key1");

	{
		let mut cmd_txn = t.begin_admin(IdentityId::system()).unwrap();
		cmd_txn.set(vec![(make_typed_key("key1").into(), make_value("value1"))]).unwrap();
		cmd_txn.commit().unwrap();
	}

	let parent = t.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		t.inner().operator_state(),
		version,
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	assert!(txn.get(slice::from_ref(&key)).unwrap()[0].is_some());
}

#[test]
fn test_contains_key_removed_returns_false() {
	let (_engine, mut parent, operators) = create_test_transaction();

	let key = make_key("key1");
	parent.set(vec![(make_typed_key("key1").into(), make_value("value1"))]).unwrap();
	let version = parent.version();

	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		version,
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));
	txn.remove(vec![key.clone()]).unwrap();

	assert!(!txn.get(slice::from_ref(&key)).unwrap()[0].is_some());
}

#[test]
fn test_contains_key_nonexistent() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	assert!(!txn.get(&[make_key("missing")]).unwrap()[0].is_some());
}

#[test]
fn test_scan_empty() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let mut iter = txn.range(TaggedKeyBoundRange::all(), RangeScope::All, WalkStep::of(1024));
	assert!(iter.next().is_none());
}

#[test]
fn test_scan_only_pending() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	txn.set(vec![make_key("b")], vec![make_value("2")]).unwrap();
	txn.set(vec![make_key("a")], vec![make_value("1")]).unwrap();
	txn.set(vec![make_key("c")], vec![make_value("3")]).unwrap();

	let items: Vec<_> = txn
		.range(TaggedKeyBoundRange::all(), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap();

	assert_eq!(items.len(), 3);
	assert_eq!(items[0].key, make_typed_key("a").into());
	assert_eq!(items[1].key, make_typed_key("b").into());
	assert_eq!(items[2].key, make_typed_key("c").into());
}

#[test]
fn test_scan_filters_removes() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	txn.set(vec![make_key("a")], vec![make_value("1")]).unwrap();
	txn.remove(vec![make_key("b")]).unwrap();
	txn.set(vec![make_key("c")], vec![make_value("3")]).unwrap();

	let items: Vec<_> = txn
		.range(TaggedKeyBoundRange::all(), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap();

	assert_eq!(items.len(), 2);
	assert_eq!(items[0].key, make_typed_key("a").into());
	assert_eq!(items[1].key, make_typed_key("c").into());
}

#[test]
fn test_range_empty() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let range = TaggedKeyBoundRange {
		start: Bound::Included(key_bound("a")),
		end: Bound::Included(key_bound("z")),
	};
	let mut iter = txn.range(range, RangeScope::All, WalkStep::of(1024));
	assert!(iter.next().is_none());
}

#[test]
fn test_range_only_pending() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	txn.set(vec![make_key("a")], vec![make_value("1")]).unwrap();
	txn.set(vec![make_key("b")], vec![make_value("2")]).unwrap();
	txn.set(vec![make_key("c")], vec![make_value("3")]).unwrap();
	txn.set(vec![make_key("d")], vec![make_value("4")]).unwrap();

	let range = TaggedKeyBoundRange {
		start: Bound::Included(key_bound("b")),
		end: Bound::Excluded(key_bound("d")),
	};
	let items: Vec<_> =
		txn.range(range, RangeScope::All, WalkStep::of(1024)).collect::<Result<Vec<_>, ValueError>>().unwrap();

	assert_eq!(items.len(), 2);
	assert_eq!(items[0].key, make_typed_key("b").into());
	assert_eq!(items[1].key, make_typed_key("c").into());
}

#[test]
fn test_prefix_empty() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let mut items = txn.range(prefix_range("test_"), RangeScope::All, WalkStep::of(1024));
	assert!(items.next().is_none());
}

#[test]
fn test_prefix_only_pending() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	txn.set(vec![make_key("test_a")], vec![make_value("1")]).unwrap();
	txn.set(vec![make_key("test_b")], vec![make_value("2")]).unwrap();
	txn.set(vec![make_key("other_c")], vec![make_value("3")]).unwrap();

	let items: Vec<_> = txn
		.range(prefix_range("test_"), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap();

	assert_eq!(items.len(), 2);
	assert_eq!(items[0].key, make_typed_key("test_a").into());
	assert_eq!(items[1].key, make_typed_key("test_b").into());
}

#[test]
fn test_writes_not_visible_to_parent() {
	let (_engine, mut parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let key = make_key("key1");
	let value = make_value("value1");

	txn.set(vec![key.clone()], vec![value.clone()]).unwrap();

	assert_eq!(get_row(&mut parent, &key), None);
}

#[test]
fn test_removes_not_visible_to_parent() {
	let (_engine, mut parent, operators) = create_test_transaction();

	let key = make_key("key1");
	let value = make_value("value1");
	parent.set(vec![(make_typed_key("key1").into(), value.clone())]).unwrap();
	assert_eq!(get_row(&mut parent, &key), Some(value.clone()));

	let parent_version = parent.version();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		parent_version,
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));
	txn.remove(vec![key.clone()]).unwrap();

	assert_eq!(get_row(&mut parent, &key), Some(value));
}
