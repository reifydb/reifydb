// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog_impl::testing_catalog;
use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{operator::state::OperatorState, pod::EncodedPodRow},
};
use reifydb_core::{commit::tracker::WriteTracker, interface::store::WalkStep};
use reifydb_flow_async::transaction::{
	DeferredParams, FlowTransaction, deferred::DeferredTransaction, forget_pass::ForgetPassExtension,
	state::StateExtension, substrate::FlowSubstrate,
};
use reifydb_model::{
	actors::pending::Pending,
	interface::catalog::flow::OperatorId,
	key::{
		any::TaggedKey,
		operator::{
			keyspace::suffix_width_of,
			state::{KeyspaceId, OperatorStateKey, group::GroupId},
		},
	},
};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	transaction::TransactionContext,
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::{interceptor::interceptors::Interceptors, multi::RangeScope};
use reifydb_value::{
	count::Count,
	util::hash::Hash128,
	value::{datetime::DateTime, identity::IdentityId},
};

const NODE: OperatorId = OperatorId(1);

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn payload() -> EncodedPodRow {
	1u64.encode_state().unwrap()
}

fn deferred(engine: &TestEngine) -> DeferredTransaction {
	let parent = engine.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	let mut txn = DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		state_query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		catalog: testing_catalog(),
		interceptors: Interceptors::new(),
		clock: Clock::Mock(MockClock::from_millis(0)),
		substrate: FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	});
	// The substrate derives an intern's row time from the batch time, so it is set here.
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	txn
}

fn seed_identity(txn: &mut DeferredTransaction, id: GroupId) {
	write(txn, id, KeyspaceId::GUEST_ROW_MAPPING, 1);
	write(txn, id, KeyspaceId::GUEST_ROW_MAPPING, 2);
}

fn write(txn: &mut DeferredTransaction, group: GroupId, keyspace: KeyspaceId, suffix: u8) {
	// the width comes from the catalogue because a suffix narrower than its keyspace declares never reaches storage
	let width = suffix_width_of(keyspace).expect("a fixture keyspace must appear in the catalogue");
	let mut bytes = vec![0u8; width];
	if let Some(last) = bytes.last_mut() {
		*last = suffix;
	}
	let key = OperatorStateKey::inner_encoded(group, keyspace, bytes);
	txn.state_set(NODE, vec![(key.clone(), payload())]).unwrap();
}

fn count(txn: &mut DeferredTransaction, group: GroupId) -> usize {
	// no single range spans a group's keyspaces, so the group filter has to happen after the scan
	txn.range(OperatorStateKey::node_range(NODE), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, _>>()
		.unwrap()
		.iter()
		.filter(|item| matches!(&item.key, TaggedKey::OperatorState(key) if key.group == group))
		.count()
}

#[test]
fn the_identity_forget_pass_erases_the_whole_range() {
	// the union operator erases a removed source row's identity inline, so a surviving mapping row would strand it
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);
	let id = GroupId::of(&EncodedKey::new(b"a-group"));
	seed_identity(&mut txn, id);

	let outcome = txn.forget_group_identity(NODE, id, 100).unwrap();

	assert_eq!(outcome.removed, Count::new(2), "both seeded mapping rows");
	assert!(!outcome.more);
	assert_eq!(count(&mut txn, id), 0, "the group's range must be empty");
}

#[test]
fn a_bounded_identity_forget_pass_reports_that_rows_remain() {
	// the union remove path runs with a small fixed limit, so a caller told "drained" too early strands the rest
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);
	let id = GroupId::of(&EncodedKey::new(b"chunky"));
	for suffix in 0..4u8 {
		write(&mut txn, id, KeyspaceId::GUEST_ROW_MAPPING, suffix);
	}

	let partial = txn.forget_group_identity(NODE, id, 2).unwrap();
	assert_eq!(partial.removed, Count::new(2));
	assert!(partial.more, "the caller must learn the group is not drained");

	let rest = txn.forget_group_identity(NODE, id, 100).unwrap();
	assert_eq!(rest.removed, Count::new(2));
	assert!(!rest.more);
	assert_eq!(count(&mut txn, id), 0);
}

#[test]
fn a_budget_stopping_between_keyspaces_resumes_where_it_left_off() {
	// Guest mappings sort before group mappings, so a pass ending mid-range must never skip the tail.
	// A group holds one group mapping row, so the budget ends exactly at the keyspace boundary.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);
	let id = GroupId::of(&EncodedKey::new(b"outlives-its-budget"));
	write(&mut txn, id, KeyspaceId::GUEST_ROW_MAPPING, 1);
	write(&mut txn, id, KeyspaceId::GUEST_ROW_MAPPING, 2);
	write(&mut txn, id, KeyspaceId::GROUP_ROW_MAPPING, 0);

	let partial = txn.forget_group_identity(NODE, id, 2).unwrap();

	assert_eq!(partial.removed, Count::new(2));
	assert!(partial.more, "the group mapping row must still be pending");

	let rest = txn.forget_group_identity(NODE, id, 100).unwrap();

	assert_eq!(rest.removed, Count::new(1), "exactly the row the budget could not reach");
	assert!(!rest.more);
	assert_eq!(count(&mut txn, id), 0, "and nothing may be left under the id");
}

#[test]
fn forgetting_one_groups_identity_leaves_its_neighbour_untouched() {
	// the ids are deliberately adjacent because that is exactly where a bad upper bound bleeds across
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);
	let id = GroupId::hashed(Hash128(0x5EED_0000_0000_0000_0000_0000_0000_0001));
	let neighbour = id.successor().expect("a mid-range id has a successor");
	seed_identity(&mut txn, id);
	seed_identity(&mut txn, neighbour);

	txn.forget_group_identity(NODE, id, 100).unwrap();

	assert_eq!(count(&mut txn, id), 0);
	assert_eq!(count(&mut txn, neighbour), 2, "the neighbour must be whole");
}

#[test]
fn a_forgotten_group_reborn_reuses_its_id() {
	// the id is a function of the key alone, so a reborn key must land back in the scope it was erased from
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);
	let bytes = EncodedKey::new(b"reborn");
	let id = GroupId::of(&bytes);
	seed_identity(&mut txn, id);
	txn.forget_group_identity(NODE, id, 100).unwrap();

	assert_eq!(GroupId::of(&bytes), id);
	assert_eq!(count(&mut txn, id), 0, "and the reborn scope must start empty");
}
