// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::Cell, ptr, slice::from_ref};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	common::{CommitVersion, OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, group::GroupId},
	},
	operator_with::ApplyWith,
	state::timer::{StateStore, TimerKind, TimerStore},
};
use reifydb_flow_async::{
	operator::{HostOperator, host::TxnHostContext},
	timer::wheel::TimerWheel,
	transaction::FlowTransaction,
};
use reifydb_runtime::context::clock::{Clock, MockClock};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		extern_c::binding::exports::{create_descriptor, create_operator_instance},
		view::ChangeView,
		windowed::member_store::MemberStore,
	},
};
use reifydb_sub_flow::operator::extern_c::ExternCOperatorHandle;
use reifydb_test_harness::operator::change::trigger;
use reifydb_testing_sdk::{builders::row_layout, in_process::transaction::TestFlowTransaction};
use reifydb_value::{config::ExtensionParams, error::ValueError, value::datetime::DateTime};

const NODE: OperatorId = OperatorId(7);
const STATE_A: OperatorId = OperatorId(71);
const STATE_B: OperatorId = OperatorId(72);
const OUTSIDER: OperatorId = OperatorId(99);
const MEMBER_INDEX: u8 = 1;
const DUE_MILLIS: i64 = 5_000;

thread_local! {
	static NAMED_STATE: Cell<OperatorId> = const { Cell::new(NODE) };
	static GUEST_SAW_ERROR: Cell<Option<bool>> = const { Cell::new(None) };
}

fn slot() -> GroupStateKey {
	let width =
		suffix_width_of(KeyspaceId::GUEST_ACCUMULATOR).expect("the guest accumulator keyspace is catalogued");
	GroupStateKey::new(GroupId::ROOT, KeyspaceId::GUEST_ACCUMULATOR, vec![0u8; width])
}

struct MemberProbe;

impl OperatorMetadata for MemberProbe {
	const NAME: &'static str = "member_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Writes one row and arms one timer through a member store";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl MountedOperator for MemberProbe {
	type Class = Windowed;

	const WINDOW: WindowRequirements = WindowRequirements {
		takes_window: false,
		kinds: &[],
		domain: WindowSizeDomain::Time,
		needs: WindowNeeds::NONE,
	};

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(MemberProbe)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Windowed>, _change: impl ChangeView) -> Result<(), SdkError> {
		// A guest error aborts the process at the boundary, so the outcome must travel out of band.
		let mut store = MemberStore::new(ctx, NAMED_STATE.with(Cell::get), MEMBER_INDEX);
		let written = store.state_set(vec![(slot(), EncodedPodRow::new(&[1]))]);
		let armed = written.and_then(|()| {
			store.arm_timer(
				DateTime::from_millis(DUE_MILLIS),
				TimerKind::Tick,
				&EncodedKey::new(Vec::new()),
			)
		});
		GUEST_SAW_ERROR.with(|cell| cell.set(Some(armed.is_err())));
		Ok(())
	}
}

fn apply_naming(txn: &mut TestFlowTransaction, state: OperatorId) -> Result<(), ValueError> {
	NAMED_STATE.with(|cell| cell.set(state));
	// SAFETY: both param pointers are null with zero length, and the handle frees the instance on drop.
	let instance = unsafe { create_operator_instance::<MemberProbe>(ptr::null(), 0, ptr::null(), 0, NODE.0) };
	assert!(!instance.is_null(), "the guest refused to create the operator");
	let mut handle =
		ExternCOperatorHandle::new(create_descriptor::<MemberProbe>(), OperatorClass::Windowed, instance, NODE);

	let change = trigger();
	let shape = change.diffs[0].post().expect("the trigger inserts")[0].bases()[0].shape().clone();
	let layout = row_layout(&shape).expect("the trigger shape has a layout");
	let output = handle.output_layout().expect("the probe reports its output layout");
	handle.bind_layouts(Some(layout), output).expect("the trigger layout binds");

	let mut host = TxnHostContext::new(txn, NODE).with_member_states(vec![STATE_A, STATE_B]);
	handle.apply(&mut host, change).map(|_| ())
}

fn transaction() -> TestFlowTransaction {
	let mut txn = TestFlowTransaction::new(CommitVersion(1), Clock::Mock(MockClock::new(0)));
	txn.set_batch_time(Some(DateTime::from_millis(0)));
	txn
}

fn stored(txn: &mut TestFlowTransaction, operator: OperatorId) -> Option<EncodedPodRow> {
	TxnHostContext::new(txn, operator).state_get(from_ref(&slot())).unwrap().pop().flatten()
}

#[test]
fn a_member_state_id_sent_over_the_wire_is_the_id_the_host_writes_under() {
	// Fails when a state callback ignores the sent operator id, so a member's row lands under the node id.
	let mut txn = transaction();

	apply_naming(&mut txn, STATE_A).expect("a member state id of the node must be accepted");
	assert_eq!(GUEST_SAW_ERROR.with(Cell::take), Some(false), "the guest's member calls must succeed");

	assert_eq!(stored(&mut txn, STATE_A), Some(EncodedPodRow::new(&[1])), "the row sits under the member id");
	assert_eq!(stored(&mut txn, STATE_B), None, "another member must not see the row");
	assert_eq!(stored(&mut txn, NODE), None, "the node id must not hold a member's row");

	let member_key = EncodedKey::new(vec![MEMBER_INDEX]);
	let due = Some(DateTime::from_millis(DUE_MILLIS));
	assert_eq!(TimerWheel::armed(NODE, &mut txn, TimerKind::Tick, &member_key).unwrap(), due);
	assert_eq!(TimerWheel::armed(STATE_A, &mut txn, TimerKind::Tick, &member_key).unwrap(), None);
}

#[test]
fn a_state_id_outside_the_node_sent_over_the_wire_fails_the_apply() {
	// Fails when the host maps an unknown sent id to the node instead of refusing the callback.
	let mut txn = transaction();

	let err = apply_naming(&mut txn, OUTSIDER).expect_err("an id outside the node must fail the apply");

	assert!(err.to_string().contains("operator 7 refused a state call for operator 99"), "got: {err}");
	assert_eq!(GUEST_SAW_ERROR.with(Cell::take), Some(true), "the guest must be told its call was refused");
	assert_eq!(stored(&mut txn, OUTSIDER), None, "nothing may be written under the refused id");
	assert_eq!(stored(&mut txn, NODE), None, "the refused write must not land under the node id");
}
