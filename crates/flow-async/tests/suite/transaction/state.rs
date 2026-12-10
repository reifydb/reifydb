// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::Bound, slice, sync::Arc};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	actors::pending::Pending,
	commit::tracker::WriteTracker,
	common::CommitVersion,
	interface::{
		catalog::{
			flow::OperatorId,
			id::{buffer::QueueId, object::TableId},
			storage::StorageId,
		},
		store::{MultiVersionRow, WalkStep},
	},
	key::{
		any::TaggedKey,
		operator::state::{
			GroupStateKey, OperatorStateKey,
			group::GroupId,
			group_key::GroupStateRange,
			mask::KeyspaceMask,
			range::{unmanaged_key, unmanaged_key_in},
		},
		queue::QueueDeduplicationKey,
		row::RowKey,
	},
	metrics::scan::DeadEntries,
	state::timer::sweep_order,
};
use reifydb_flow::txn::FlowGet;
use reifydb_flow_async::transaction::{
	DeferredParams, FlowTransaction,
	deferred::DeferredTransaction,
	state::{StateExtension, StateRange},
	substrate::{FlowSubstrate, operator_section},
};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	transaction::TransactionContext,
};
use reifydb_store_operator::types::{LayeredPre, OperatorWrite, classify_slice};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::{interceptor::interceptors::Interceptors, multi::RangeScope};
use reifydb_value::{
	byte_size::ByteSize,
	util::hash::Hash128,
	value::{identity::IdentityId, row_number::RowNumber},
};

use crate::transaction::common::{create_test_transaction, deferred_params, next_lsn};

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn seed_state_row(engine: &TestEngine, operator: OperatorId, key: &GroupStateKey, row: EncodedPodRow) {
	// Stands in for a prior slice's success-side operator state apply.
	let store = engine.inner().operator_state();
	let encoded = EncodedKey::new(key.as_slice());
	let write = match store
		.state_get(operator, &[GroupStateKey::bound_unchecked(encoded.clone())])
		.unwrap()
		.pop()
		.flatten()
	{
		Some(pre) => OperatorWrite::Replace {
			operator,
			key: key.clone(),
			pre_value_bytes: ByteSize::from_bytes(pre.bytes().len() as u64),
			post: row,
		},
		None => OperatorWrite::Insert {
			operator,
			key: key.clone(),
			post: row,
		},
	};
	store.apply_batch_with_checkpoints(&[write], &[], &[], Some(next_lsn())).unwrap();
}

fn seed_state_tombstone(engine: &TestEngine, operator: OperatorId, key: &GroupStateKey) {
	// A remove of a key the persistent tier never held leaves a masking entry in the resident map. Those pages
	// come back full and carry no rows, which is what makes a scan believe it has reached the end.
	engine.inner()
		.operator_state()
		.apply_batch_with_checkpoints(
			&[OperatorWrite::Remove {
				operator,
				key: key.clone(),
				pre: LayeredPre::Absent,
			}],
			&[],
			&[],
			Some(next_lsn()),
		)
		.unwrap();
}

fn deferred_shared(engine: &TestEngine) -> DeferredTransaction {
	// Shares the engine's operator state store like every production deferred txn.
	let parent = engine.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		state_query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		catalog: Catalog::testing(),
		interceptors: Interceptors::new(),
		clock: Clock::Mock(MockClock::from_millis(1000)),
		substrate: FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	})
}

fn key_range(start: Bound<&str>, end: Bound<&str>) -> GroupStateRange {
	// Fixture keys share one group and keyspace, so a keyspace range spans exactly the old byte range.
	let (group, keyspace, _) = OperatorStateKey::decode_inner(make_key("any").as_slice()).unwrap();
	let suffix = |name: &str| OperatorStateKey::decode_inner(make_key(name).as_slice()).unwrap().2.to_vec();
	GroupStateRange::Keyspace {
		group,
		keyspace,
		start: start.map(suffix),
		end: end.map(suffix),
	}
}

fn scan_operator(txn: &mut DeferredTransaction, operator: OperatorId) -> Vec<MultiVersionRow<TaggedKey>> {
	txn.range(OperatorStateKey::node_range(operator), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
}

fn make_key(s: &str) -> GroupStateKey {
	// Framed as an operator composes its keys, or these tests would assert against a key reclamation could
	// prefix-delete.
	unmanaged_key(s.as_bytes()).expect("a fixture name must fit the keyspace's id width").into()
}

fn make_value(s: &str) -> EncodedPodRow {
	EncodedPodRow::new(s.as_bytes())
}

fn full_key(operator: OperatorId, key: &GroupStateKey) -> TaggedKey {
	let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())
		.expect("scoped state keys must carry a structured inner encoding");
	OperatorStateKey::new(operator, group, keyspace, suffix).into()
}

fn stamped_row(payload: &[u8]) -> EncodedPodRow {
	EncodedPodRow::new(payload)
}

#[test]
fn test_state_get_set() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let operator_id = OperatorId(1);
	let key = make_key("state_key");
	let value = make_value("state_value");

	txn.state_set(operator_id, vec![(key.clone(), value.clone())]).unwrap();

	let result = txn.state_get(operator_id, slice::from_ref(&key)).unwrap().pop().flatten();
	assert_eq!(result, Some(value));
}

#[test]
fn test_state_get_nonexistent() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let operator_id = OperatorId(1);
	let key = make_key("missing");

	let result = txn.state_get(operator_id, slice::from_ref(&key)).unwrap().pop().flatten();
	assert_eq!(result, None);
}

#[test]
fn test_state_remove() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let operator_id = OperatorId(1);
	let key = make_key("state_key");
	let value = make_value("state_value");

	txn.state_set(operator_id, vec![(key.clone(), value.clone())]).unwrap();
	assert_eq!(txn.state_get(operator_id, slice::from_ref(&key)).unwrap().pop().flatten(), Some(value));

	txn.state_remove(operator_id, slice::from_ref(&key)).unwrap();
	assert_eq!(txn.state_get(operator_id, slice::from_ref(&key)).unwrap().pop().flatten(), None);
}

#[test]
fn test_state_isolation_between_nodes() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let node1 = OperatorId(1);
	let node2 = OperatorId(2);
	let key = make_key("same_key");

	txn.state_set(node1, vec![(key.clone(), make_value("node1_value"))]).unwrap();
	txn.state_set(node2, vec![(key.clone(), make_value("node2_value"))]).unwrap();

	assert_eq!(
		txn.state_get(node1, slice::from_ref(&key)).unwrap().pop().flatten(),
		Some(make_value("node1_value"))
	);
	assert_eq!(
		txn.state_get(node2, slice::from_ref(&key)).unwrap().pop().flatten(),
		Some(make_value("node2_value"))
	);
}

#[test]
fn test_state_scan_all() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let operator_id = OperatorId(1);

	txn.state_set(operator_id, vec![(make_key("key1"), make_value("value1"))]).unwrap();
	txn.state_set(operator_id, vec![(make_key("key2"), make_value("value2"))]).unwrap();
	txn.state_set(operator_id, vec![(make_key("key3"), make_value("value3"))]).unwrap();

	let items = scan_operator(&mut txn, operator_id);

	assert_eq!(items.len(), 3);
}

#[test]
fn test_state_scan_only_own_node() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let node1 = OperatorId(1);
	let node2 = OperatorId(2);

	txn.state_set(node1, vec![(make_key("key1"), make_value("value1"))]).unwrap();
	txn.state_set(node1, vec![(make_key("key2"), make_value("value2"))]).unwrap();
	txn.state_set(node2, vec![(make_key("key3"), make_value("value3"))]).unwrap();

	let items = scan_operator(&mut txn, node1);
	assert_eq!(items.len(), 2);

	let items = scan_operator(&mut txn, node2);
	assert_eq!(items.len(), 1);
}

#[test]
fn test_state_scan_empty() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let operator_id = OperatorId(1);

	assert!(scan_operator(&mut txn, operator_id).is_empty());
}

#[test]
fn test_state_range_all() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let operator_id = OperatorId(1);

	txn.state_set(operator_id, vec![(make_key("a"), make_value("1"))]).unwrap();
	txn.state_set(operator_id, vec![(make_key("b"), make_value("2"))]).unwrap();
	txn.state_set(operator_id, vec![(make_key("c"), make_value("3"))]).unwrap();
	txn.state_set(operator_id, vec![(make_key("d"), make_value("4"))]).unwrap();

	let range = key_range(Bound::Included("b"), Bound::Excluded("d"));
	let iter = txn.state_range(operator_id, StateRange::forward(range, "test")).unwrap();
	let items: Vec<_> = iter.items.into_iter().collect();

	assert_eq!(items.len(), 2);
}

#[test]
fn test_state_multiple_nodes() {
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));

	let node1 = OperatorId(1);
	let node2 = OperatorId(2);
	let node3 = OperatorId(3);

	txn.state_set(node1, vec![(make_key("a"), make_value("n1_a"))]).unwrap();
	txn.state_set(node1, vec![(make_key("b"), make_value("n1_b"))]).unwrap();
	txn.state_set(node2, vec![(make_key("a"), make_value("n2_a"))]).unwrap();
	txn.state_set(node3, vec![(make_key("c"), make_value("n3_c"))]).unwrap();

	assert_eq!(txn.state_get(node1, &[make_key("a")]).unwrap().pop().flatten(), Some(make_value("n1_a")));
	assert_eq!(txn.state_get(node1, &[make_key("b")]).unwrap().pop().flatten(), Some(make_value("n1_b")));
	assert_eq!(txn.state_get(node2, &[make_key("a")]).unwrap().pop().flatten(), Some(make_value("n2_a")));
	assert_eq!(txn.state_get(node3, &[make_key("c")]).unwrap().pop().flatten(), Some(make_value("n3_c")));

	assert_eq!(txn.state_get(node2, &[make_key("b")]).unwrap().pop().flatten(), None);
	assert_eq!(txn.state_get(node3, &[make_key("a")]).unwrap().pop().flatten(), None);
}

#[test]
fn a_state_write_replaces_the_seeded_row_wholesale() {
	// A state_set over a seeded row must replace it wholesale, or a merging write would leave the seeded body
	// readable.
	let engine = TestEngine::new();
	let operator_id = OperatorId(1);
	let key = make_key("acc");
	seed_state_row(&engine, operator_id, &key, stamped_row(b"v0"));

	let mut txn = deferred_shared(&engine);

	assert!(txn.state_get(operator_id, slice::from_ref(&key)).unwrap().pop().flatten().is_some());
	txn.state_set(operator_id, vec![(key.clone(), stamped_row(b"v1"))]).unwrap();

	let stored = txn.state_get(operator_id, slice::from_ref(&key)).unwrap().pop().flatten().unwrap();
	assert_eq!(stored.body(), b"v1");
}

#[test]
fn deferred_reads_owned_rows_at_state_version() {
	// A restart puts a flow's own rows above the version its next slice pins, so owned-row keys must route through
	// state_query.
	let engine = TestEngine::new();
	let row_key = RowKey::new(StorageId::table(TableId(7)), RowNumber(1));
	let row_key_encoded = row_key.encode();
	let row_value = make_value("own_row").into_bytes();

	let mut cmd = engine.begin_command(IdentityId::system()).unwrap();
	cmd.track_partition_writes_only().unwrap();
	cmd.set(vec![(
		QueueDeduplicationKey::new(QueueId(1), b"warmup".iter().map(|b| !b).collect::<Vec<u8>>()).into(),
		make_value("w").into_bytes(),
	)])
	.unwrap();
	let low_version = cmd.commit_unchecked().unwrap().version;

	let mut cmd = engine.begin_command(IdentityId::system()).unwrap();
	cmd.track_partition_writes_only().unwrap();
	cmd.set(vec![(row_key.clone().into(), row_value.clone())]).unwrap();
	let committed_at = cmd.commit_unchecked().unwrap().version;
	assert!(low_version < committed_at);

	let mut txn = DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version: low_version,
		pending: Pending::new(),
		query: Some(engine.multi().begin_query(engine.multi().generate_transaction_id()).unwrap()),
		state_query: Some(engine.multi().begin_query(engine.multi().generate_transaction_id()).unwrap()),
		catalog: Catalog::testing(),
		interceptors: engine.create_interceptors(),
		clock: engine.clock().clone(),
		substrate: FlowSubstrate::new(engine.inner().dictionary_allocators(), WriteTracker::detached()),
		lookup: None,
	});
	assert_eq!(
		txn.get(slice::from_ref(&row_key_encoded)).unwrap().pop().flatten(),
		Some(row_value.clone()),
		"a deferred txn pinned below the flow's own commit must read its rows at the state version"
	);
	assert!(txn.get(slice::from_ref(&row_key_encoded)).unwrap()[0].is_some());
}

#[test]
fn a_pending_remove_hides_the_stored_row_it_deleted_from_the_last_read() {
	// The flow layer merges its pending writes over the store the same way the store merges buffer over
	// sqlite, and it has the same resurrection hazard: a pending Remove on the greatest key must not let
	// the store's copy of that key answer as the last row. The overlay has to keep walking down, and it
	// must re-ask the store below the suppressed key rather than reuse the candidate it already holds.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	seed_state_row(&engine, operator, &make_key("a"), make_value("low"));
	seed_state_row(&engine, operator, &make_key("b"), make_value("high"));
	let range = || key_range(Bound::Included("a"), Bound::Included("z"));

	let mut txn = deferred_shared(&engine);
	assert_eq!(
		txn.state_last(operator, range()).unwrap().map(|r| r.key),
		Some(full_key(operator, &make_key("b"))),
		"both rows must start out visible"
	);

	txn.state_remove(operator, &[make_key("b")]).unwrap();

	assert_eq!(
		txn.state_last(operator, range()).unwrap().map(|r| r.key),
		Some(full_key(operator, &make_key("a"))),
		"the pending remove on the greatest key must fall through to the next stored row below it"
	);

	txn.state_remove(operator, &[make_key("a")]).unwrap();

	assert_eq!(
		txn.state_last(operator, range()).unwrap().map(|r| r.key),
		None,
		"a range whose every stored row is pending-removed has no last row"
	);
}

#[test]
fn a_last_read_walks_past_more_pending_removes_than_one_page_holds() {
	// The overlay now pulls pending writes in pages from the greatest key down instead of collecting the
	// whole range. A page boundary the walk does not step past either repeats the same page forever or
	// stops on a key it already suppressed, which reports a removed row as the range's last one.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	let names: Vec<String> = (0..=65).map(|n| format!("k{n:03}")).collect();
	for name in &names {
		seed_state_row(&engine, operator, &make_key(name), make_value("row"));
	}
	let range = || key_range(Bound::Included("k000"), Bound::Included("k999"));

	let mut txn = deferred_shared(&engine);
	assert_eq!(
		txn.state_last(operator, range()).unwrap().map(|r| r.key),
		Some(full_key(operator, &make_key("k065"))),
		"the greatest seeded row must answer before anything is removed"
	);

	for name in &names[1..] {
		txn.state_remove(operator, &[make_key(name)]).unwrap();
	}

	assert_eq!(
		txn.state_last(operator, range()).unwrap().map(|r| r.key),
		Some(full_key(operator, &make_key("k000"))),
		"65 pending removes outrun a 64 key page, so the walk must cross the boundary to reach the row below them"
	);
}

#[test]
fn a_deferred_state_write_still_classifies_against_the_durable_pre_image() {
	// The write path no longer reads a pre-image; operator_section sizes every unclassified key in one
	// batch at drain. A key that is already durable must still emit Replace carrying its exact byte size,
	// and an unseen key must emit Insert. Falsified by skipping the store probe or by claiming Absent for
	// the seeded key, which turns the Replace into an Insert and drifts the census by the pre-image size
	// forever.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	let seeded = make_key("durable");
	let fresh = make_key("fresh");

	seed_state_row(&engine, operator, &seeded, make_value("0123456789"));

	let store = engine.inner().operator_state();
	let seeded_inner = EncodedKey::new(seeded.as_slice());
	let fresh_inner = EncodedKey::new(fresh.as_slice());
	let expected_pre = ByteSize::from_bytes(
		store.state_get(operator, &[GroupStateKey::bound_unchecked(seeded_inner.clone())])
			.unwrap()
			.pop()
			.flatten()
			.expect("seeded row must be durable before the write")
			.bytes()
			.len() as u64,
	);

	let mut txn = deferred_shared(&engine);
	txn.state_set(operator, vec![(seeded.clone(), make_value("replacement"))]).unwrap();
	txn.state_set(operator, vec![(fresh.clone(), make_value("new"))]).unwrap();

	let pending = txn.take_pending();
	let (slice, sizes) = operator_section(&store, &pending, &[], &[]).unwrap();
	let writes = classify_slice(&slice, &sizes);

	let replace = writes
		.iter()
		.find_map(|write| match write {
			OperatorWrite::Replace {
				key,
				pre_value_bytes,
				..
			} if key.as_encoded() == &seeded_inner => Some(*pre_value_bytes),
			_ => None,
		})
		.expect("a write over a durable row must classify as Replace");
	assert_eq!(
		replace, expected_pre,
		"the deferred classification must carry the durable pre-image size, not a guess"
	);

	assert!(
		writes.iter().any(
			|write| matches!(write, OperatorWrite::Insert { key, .. } if key.as_encoded() == &fresh_inner)
		),
		"a write over a key with no durable row must classify as Insert"
	);
	assert!(
		!writes.iter().any(
			|write| matches!(write, OperatorWrite::Replace { key, .. } if key.as_encoded() == &fresh_inner)
		),
		"an absent key must never be claimed as Replace"
	);
}

#[test]
fn a_state_range_whose_head_is_all_tombstones_still_reaches_the_row_behind_them() {
	// The store caps how far one page walks and answers with no rows plus a resume point. A scan that reads an
	// empty page as the end of the range silently drops every row sitting behind the graveyard, and a short
	// answer is indistinguishable from a correct one at the caller.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	for index in 0..64 {
		seed_state_tombstone(&engine, operator, &make_key(&format!("a{index:03}")));
	}
	seed_state_row(&engine, operator, &make_key("zzzz"), make_value("behind"));

	let mut txn = deferred_shared(&engine);
	let range = key_range(Bound::Included("a000"), Bound::Included("zzzz"));
	let batch = txn.state_range(operator, StateRange::forward(range, "test").limit(1)).unwrap();

	assert_eq!(
		batch.items.len(),
		1,
		"the row behind the tombstone run must survive a scan that had to stop and resume to reach it"
	);
}

fn grouped_key(group: GroupId, name: &str) -> GroupStateKey {
	unmanaged_key_in(group, name.as_bytes()).expect("a fixture name must fit the keyspace's id width").into()
}

#[test]
fn a_group_range_answers_exactly_what_the_per_group_ranges_answer() {
	// This read replaces one state_range per group with one call for the whole set. If the two disagree
	// on rows or on order the forget pass spends its budget on a different set than it used to, and a group
	// it believes it finished can still hold state.
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));
	let operator = OperatorId(1);
	let groups: Vec<GroupId> = (1..=3u128).map(|i| GroupId::hashed(Hash128(i))).collect();
	for group in &groups {
		for suffix in ["a", "b"] {
			txn.state_set(operator, vec![(grouped_key(*group, suffix), make_value(suffix))]).unwrap();
		}
	}

	let batched: Vec<TaggedKey> = txn
		.state_group_range(operator, &groups, 64, KeyspaceMask::all())
		.unwrap()
		.items
		.into_iter()
		.map(|row| row.key)
		.collect();

	let mut expected: Vec<TaggedKey> = Vec::new();
	for group in sweep_order(&groups) {
		let range = GroupStateRange::Group(group);
		let batch = txn.state_range(operator, StateRange::forward(range, "test")).unwrap();
		expected.extend(batch.items.into_iter().map(|row| row.key));
	}

	assert_eq!(batched.len(), 6, "two rows in each of the three groups");
	assert_eq!(batched, expected, "the batched read must match the per-group reads row for row and in order");
}

#[test]
fn a_group_range_honours_a_pending_write_that_storage_has_never_seen() {
	// The batched read merges pending over one storage page instead of per group. A pending remove that
	// the merge drops would resurrect a forgotten row, and a pending insert it misses would be orphaned.
	let (_engine, parent, operators) = create_test_transaction();
	let mut txn = DeferredTransaction::new(deferred_params(
		&parent,
		operators,
		CommitVersion(1),
		Catalog::testing(),
		Interceptors::new(),
		Clock::Mock(MockClock::from_millis(1000)),
	));
	let operator = OperatorId(1);
	let groups: Vec<GroupId> = (1..=2u128).map(|i| GroupId::hashed(Hash128(i))).collect();
	let doomed = grouped_key(groups[0], "a");
	let added = grouped_key(groups[1], "b");
	txn.state_set(operator, vec![(doomed.clone(), make_value("1"))]).unwrap();
	txn.state_set(operator, vec![(grouped_key(groups[1], "a"), make_value("2"))]).unwrap();
	txn.state_remove(operator, slice::from_ref(&doomed)).unwrap();
	txn.state_set(operator, vec![(added.clone(), make_value("3"))]).unwrap();

	let keys: Vec<TaggedKey> = txn
		.state_group_range(operator, &groups, 64, KeyspaceMask::all())
		.unwrap()
		.items
		.into_iter()
		.map(|row| row.key)
		.collect();

	assert!(!keys.contains(&full_key(operator, &doomed)), "a pending remove must not come back from storage");
	assert!(keys.contains(&full_key(operator, &added)), "a pending insert must be visible to the batched read");
}

#[test]
fn a_range_read_is_billed_to_the_operator_that_made_it() {
	// Each read must land on its own operator, otherwise the metric blames the wrong node for a slow walk.
	let engine = TestEngine::new();
	for name in ["a", "b", "c"] {
		seed_state_row(&engine, OperatorId(7), &make_key(name), make_value(name));
	}
	seed_state_row(&engine, OperatorId(8), &make_key("a"), make_value("a"));
	let mut txn = deferred_shared(&engine);

	let range = key_range(Bound::Unbounded, Bound::Unbounded);
	let rows = txn.state_range(OperatorId(7), StateRange::forward(range, "test")).unwrap();

	assert_eq!(rows.items.len(), 3);
	let totals = txn.take_read_totals();
	assert_eq!(totals.keys().copied().collect::<Vec<_>>(), vec![OperatorId(7)]);
	let read = totals[&OperatorId(7)];
	assert!(read.memory_rows_read >= 3, "the three memory rows must be counted, got {}", read.memory_rows_read);
	assert_eq!(read.stored_rows_read, 0, "rows never flushed must never count as stored");
	assert!(read.page_requests >= 1, "the walk must count at least one page request");
	assert!(txn.take_read_totals().is_empty(), "taking the totals must leave none behind");
}

#[test]
fn a_group_read_is_billed_to_the_operator_that_made_it() {
	// A group read must be counted like a range read, otherwise the forget pass reads for free.
	let engine = TestEngine::new();
	let groups: Vec<GroupId> = (1..=2u128).map(|i| GroupId::hashed(Hash128(i))).collect();
	for group in &groups {
		for name in ["a", "b"] {
			seed_state_row(&engine, OperatorId(7), &grouped_key(*group, name), make_value(name));
		}
	}
	let mut txn = deferred_shared(&engine);

	let batch = txn.state_group_range(OperatorId(7), &groups, 64, KeyspaceMask::all()).unwrap();

	assert_eq!(batch.items.len(), 4);
	let totals = txn.take_read_totals();
	assert_eq!(totals.keys().copied().collect::<Vec<_>>(), vec![OperatorId(7)]);
	let read = totals[&OperatorId(7)];
	assert!(read.memory_rows_read >= 4, "the four memory rows must be counted, got {}", read.memory_rows_read);
	assert_eq!(read.stored_rows_read, 0, "rows never flushed must never count as stored");
	assert!(read.page_requests >= 1, "the group read must count at least one page request");
}

#[test]
fn two_reads_by_one_operator_add_up_in_the_transaction() {
	// A second read must add to the first, otherwise the transaction hands over only its last read.
	let engine = TestEngine::new();
	seed_state_row(&engine, OperatorId(7), &make_key("a"), make_value("a"));
	let mut txn = deferred_shared(&engine);

	let range = || StateRange::forward(key_range(Bound::Unbounded, Bound::Unbounded), "test");
	txn.state_range(OperatorId(7), range()).unwrap();
	let once = txn.read_totals[&OperatorId(7)];
	txn.state_range(OperatorId(7), range()).unwrap();
	let twice = txn.read_totals[&OperatorId(7)];

	assert_eq!(twice.stored_rows_read, once.stored_rows_read * 2);
	assert_eq!(twice.page_requests, once.page_requests * 2);
}

#[test]
fn a_state_first_walks_a_tombstone_head_once_and_returns_the_row_behind_it() {
	// A finder that loses its walk position between store trips walks the same dead entries again on each trip.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	for index in 0..200 {
		seed_state_tombstone(&engine, operator, &make_key(&format!("a{index:03}")));
	}
	seed_state_row(&engine, operator, &make_key("zzzz"), make_value("behind"));

	let mut txn = deferred_shared(&engine);
	let range = key_range(Bound::Included("a000"), Bound::Included("zzzz"));
	let dead = DeadEntries::sample();
	let first = txn.state_first(operator, range, "test").unwrap();

	assert_eq!(first.map(|row| row.key), Some(full_key(operator, &make_key("zzzz"))), "the live row must be found");
	assert_eq!(dead.since(), 200, "each of the 200 dead entries must be walked exactly once");
}

#[test]
fn a_state_first_sees_a_row_the_transaction_wrote_and_skips_one_it_removed() {
	// A finder that reads the store alone returns a row this transaction already removed.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	seed_state_row(&engine, operator, &make_key("b"), make_value("stored"));
	seed_state_row(&engine, operator, &make_key("d"), make_value("stored"));

	let mut txn = deferred_shared(&engine);
	let range = key_range(Bound::Included("a"), Bound::Included("z"));
	txn.state_remove(operator, &[make_key("b")]).unwrap();
	let after_remove = txn.state_first(operator, range.clone(), "test").unwrap();
	txn.state_set(operator, vec![(make_key("c"), make_value("pending"))]).unwrap();
	let after_set = txn.state_first(operator, range, "test").unwrap();

	assert_eq!(after_remove.map(|row| row.key), Some(full_key(operator, &make_key("d"))));
	assert_eq!(after_set.map(|row| row.key), Some(full_key(operator, &make_key("c"))));
}

#[test]
fn a_limited_state_range_answers_more_only_when_a_visible_row_follows_the_limit() {
	// A read that asks the store for the bare limit comes back short once pending removes hide stored rows.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	for name in ["r1", "r2", "r3", "r4", "r5"] {
		seed_state_row(&engine, operator, &make_key(name), make_value("stored"));
	}

	let mut txn = deferred_shared(&engine);
	txn.state_remove(operator, &[make_key("r1"), make_key("r2")]).unwrap();
	let range = key_range(Bound::Included("r1"), Bound::Included("r5"));
	let keys = |names: &[&str]| names.iter().map(|name| full_key(operator, &make_key(name))).collect::<Vec<_>>();

	let exact = txn.state_range(operator, StateRange::forward(range.clone(), "test").limit(3)).unwrap();
	let short = txn.state_range(operator, StateRange::forward(range.clone(), "test").limit(2)).unwrap();
	txn.state_set(operator, vec![(make_key("r0"), make_value("pending"))]).unwrap();
	let wide = key_range(Bound::Included("r0"), Bound::Included("r5"));
	let fresh = txn.state_range(operator, StateRange::forward(wide, "test").limit(3)).unwrap();

	assert_eq!(exact.items.iter().map(|row| row.key.clone()).collect::<Vec<_>>(), keys(&["r3", "r4", "r5"]));
	assert!(!exact.has_more, "three visible rows at a limit of three leave nothing");
	assert_eq!(short.items.iter().map(|row| row.key.clone()).collect::<Vec<_>>(), keys(&["r3", "r4"]));
	assert!(short.has_more, "three visible rows at a limit of two leave one");
	assert_eq!(fresh.items.iter().map(|row| row.key.clone()).collect::<Vec<_>>(), keys(&["r0", "r3", "r4"]));
	assert!(fresh.has_more, "a pending row ahead of the page pushes a stored row past the limit");
}

#[test]
fn a_limited_state_range_counts_a_pending_row_past_the_stored_ones_and_a_replaced_row_once() {
	// A merge that trusts the store's answer for more misses a pending row behind the last stored one.
	let engine = TestEngine::new();
	let operator = OperatorId(1);
	for name in ["r1", "r2", "r3"] {
		seed_state_row(&engine, operator, &make_key(name), make_value("stored"));
	}

	let mut txn = deferred_shared(&engine);
	txn.state_set(operator, vec![(make_key("r2"), make_value("pending")), (make_key("r9"), make_value("pending"))])
		.unwrap();
	let range = key_range(Bound::Included("r1"), Bound::Included("r9"));
	let keys = |names: &[&str]| names.iter().map(|name| full_key(operator, &make_key(name))).collect::<Vec<_>>();
	let all = ["r1", "r2", "r3", "r9"];

	for limit in 1..=5usize {
		let page = txn.state_range(operator, StateRange::forward(range.clone(), "test").limit(limit)).unwrap();
		let cut = limit.min(all.len());

		assert_eq!(
			page.items.iter().map(|row| row.key.clone()).collect::<Vec<_>>(),
			keys(&all[..cut]),
			"a limit of {limit} must hold the first {cut} visible rows, each once"
		);
		assert_eq!(
			page.has_more,
			all.len() > limit,
			"a limit of {limit} must say whether a visible row follows"
		);
		if let Some(replaced) = page.items.iter().find(|row| row.key == full_key(operator, &make_key("r2"))) {
			assert_eq!(replaced.bytes, make_value("pending").into_bytes(), "the pending value must win");
		}
	}
}
