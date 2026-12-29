// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::Windows,
};

use super::*;
use crate::{engine::forget_scans::ForgetScans, operator::state::due::managed_latest_key};

const OP: OperatorId = OperatorId(1);
const MINTS: DictionaryId = DictionaryId(1);
const OTHER: DictionaryId = DictionaryId(2);

struct Stub;

impl HostOperator for Stub {
	fn id(&self) -> OperatorId {
		OperatorId(1)
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}
}

fn seconds(seconds: i64) -> Duration {
	Duration::from_milliseconds_const(seconds * 1_000)
}

fn operator(with: ApplyWith) -> ApplyOperator {
	ApplyOperator::new(None, OperatorId(1), Box::new(Stub), &with).unwrap()
}

#[test]
fn a_windowed_apply_holds_by_size_plus_drop() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(seconds(60)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(seconds(30))),
		forget: None,
	};

	assert_eq!(operator(with).seal_span(), Some(seconds(90)));
}

#[test]
fn an_apply_without_a_window_holds_by_its_drop() {
	let with = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: Some(WithSpan::Duration(seconds(30))),
		forget: None,
	};

	assert_eq!(operator(with).seal_span(), Some(seconds(30)));
}

#[test]
fn an_apply_without_a_window_or_drop_holds_nothing() {
	let with = ApplyWith::default();

	assert_eq!(operator(with).seal_span(), None);
}

#[test]
fn a_slot_window_holds_nothing_in_the_engine() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: Some(WithSpan::Slots(2)),
		forget: None,
	};

	assert_eq!(operator(with).seal_span(), None);
}

#[test]
fn a_rolling_apply_holds_by_the_rolling_rule() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(seconds(120)),
				lag: Some(seconds(10)),
				pane: None,
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: Some(WithSpan::Duration(seconds(5))),
		forget: None,
	};

	assert_eq!(operator(with).seal_span(), Some(seconds(135)));
}

#[test]
fn a_zero_span_reports_none() {
	let with = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: Some(WithSpan::Duration(Duration::zero())),
		forget: None,
	};

	assert_eq!(operator(with).seal_span(), None);
}

#[test]
fn forget_feeds_the_forget_pass_and_never_the_hold() {
	let with = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: Some(WithSpan::Duration(seconds(30))),
		forget: Some(seconds(120)),
	};
	let operator = operator(with);

	assert_eq!(operator.seal_span(), Some(seconds(30)));
	assert_eq!(operator.forget(), Some(seconds(120)));
}

#[test]
fn the_drop_falls_back_to_the_forget_and_never_the_forget_to_the_drop() {
	let forget_alone = operator(ApplyWith {
		forget: Some(seconds(30)),
		..ApplyWith::default()
	});
	let drop_alone = operator(ApplyWith {
		drop: Some(WithSpan::Duration(seconds(30))),
		..ApplyWith::default()
	});

	assert_eq!(forget_alone.input_seal, Some(seconds(30)));
	assert_eq!(forget_alone.seal_span(), Some(seconds(30)));
	assert_eq!(forget_alone.forget(), Some(seconds(30)));
	assert_eq!(drop_alone.input_seal, Some(seconds(30)));
	assert_eq!(drop_alone.seal_span(), Some(seconds(30)));
	assert_eq!(drop_alone.forget(), None);
}

#[test]
fn a_zero_forget_alone_gives_a_zero_drop_and_no_hold() {
	let with = ApplyWith {
		windows: Windows::NoWindow {
			immutable: None,
		},
		drop: None,
		forget: Some(Duration::zero()),
	};
	let operator = operator(with);

	assert_eq!(operator.seal_span(), None);
	assert_eq!(operator.input_seal, Some(Duration::zero()));
	assert_eq!(operator.forget(), Some(Duration::zero()));
}

use std::{
	num::NonZeroU64,
	ops::Bound,
	slice::from_ref,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
};

use reifydb_codec::row::{operator::state::decode, pod::EncodedPodRow};
use reifydb_core::{actors::flow::ForgetScanned, interface::store::RowLimit};
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{id::object::TableId, object::ObjectId},
	key::operator::{
		keyspace::{due::CustomManagedDueKey, timer::TimerWheelKey},
		state::{
			GroupStateKey, KeyspaceId,
			group::GroupId,
			mask::KeyspaceMask,
			range::{managed_key_in, unmanaged_key_in},
		},
	},
	state::{timer::StateStore, typed::SuffixBytes},
};
use reifydb_store_operator::api::StateRead;
use reifydb_testing::engine::TestEngine;
use reifydb_value::{factory::time::secs, util::hash::Hash128};

use crate::{
	operator::{host::TxnHostContext, state::tests::whole_keyspace},
	timer::wheel::TimerWheel,
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		operator_queue::OperatorQueueExtension,
		state::{StateExtension, StateRange},
		substrate::tests::persist,
		tests::FlowTxn,
	},
};

struct Probe {
	timers: Arc<AtomicUsize>,
}

impl HostOperator for Probe {
	fn id(&self) -> OperatorId {
		OP
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(change.into())
	}

	fn on_timer(
		&mut self,
		_host: &mut dyn HostContext,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		self.timers.fetch_add(1, Ordering::SeqCst);
		Ok(None)
	}
}

fn managed(forget_secs: u64) -> (ApplyOperator, Arc<AtomicUsize>) {
	let timers = Arc::new(AtomicUsize::new(0));
	let with = ApplyWith {
		forget: Some(secs(forget_secs)),
		..ApplyWith::default()
	};
	let probe = Probe {
		timers: Arc::clone(&timers),
	};
	(ApplyOperator::new(None, OP, Box::new(probe), &with).unwrap(), timers)
}

fn forget_pass_txn(engine: &TestEngine) -> DeferredTransaction {
	engine.flow_txn().at(CommitVersion(7)).deferred()
}

fn group(n: u128) -> GroupId {
	GroupId::hashed(Hash128(n))
}

fn managed_key(group: GroupId) -> GroupStateKey {
	managed_key_in(group, b"k").expect("a fixture id fits the keyspace").into()
}

fn write_at(
	txn: &mut DeferredTransaction,
	millis: i64,
	forget: Option<Duration>,
	key: &GroupStateKey,
) -> Result<(), ValueError> {
	txn.set_batch_time(Some(DateTime::from_millis(millis)));
	TxnHostContext::with_forget(txn, OP, forget).state_set(vec![(key.clone(), EncodedPodRow::new(&[1]))])
}

fn write_many_at(
	txn: &mut DeferredTransaction,
	millis: i64,
	forget: Option<Duration>,
	keys: &[GroupStateKey],
) -> Result<(), ValueError> {
	txn.set_batch_time(Some(DateTime::from_millis(millis)));
	TxnHostContext::with_forget(txn, OP, forget)
		.state_set(keys.iter().map(|key| (key.clone(), EncodedPodRow::new(&[1]))).collect())
}

fn keys(txn: &mut DeferredTransaction, group: GroupId, keyspace: KeyspaceId) -> usize {
	txn.state_range(OP, StateRange::forward(whole_keyspace(group, keyspace), "test")).unwrap().items.len()
}

fn due_entries(txn: &mut DeferredTransaction) -> usize {
	queued_dues(txn).len()
}

fn latest_entries(txn: &mut DeferredTransaction) -> usize {
	keys(txn, GroupId::ROOT, KeyspaceId::CUSTOM_MANAGED_LATEST)
}

fn forget_pass_timers(txn: &mut DeferredTransaction) -> Vec<i64> {
	let mut dues: Vec<i64> = txn
		.operator_queue_peek(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, Bound::Unbounded, usize::MAX)
		.into_iter()
		.filter_map(|(key, _)| {
			let wheel = TimerWheelKey::from_suffix_bytes(key.as_slice()).expect("a wheel row must decode");
			(wheel.kind.0 == TimerKind::ForgetPass).then_some(wheel.due.0.to_millis())
		})
		.collect();
	dues.sort();
	dues
}

fn fire(
	operator: &mut ApplyOperator,
	txn: &mut DeferredTransaction,
	kind: TimerKind,
	millis: i64,
) -> Option<OperatorOutput> {
	let mut host = TxnHostContext::with_forget(txn, OP, operator.forget());
	operator.on_timer(
		&mut host,
		Timer {
			due: DateTime::from_millis(millis),
			kind,
			key: EncodedKey::new(Vec::new()),
		},
	)
	.unwrap()
}

fn fire_and_free(
	engine: &TestEngine,
	operator: &mut ApplyOperator,
	txn: &mut DeferredTransaction,
	millis: i64,
) -> Option<OperatorOutput> {
	// The pass only queues groups, so without a scan and its answer no row is ever freed.
	let store = engine.inner().operator_state();
	let emitted = fire(operator, txn, TimerKind::ForgetPass, millis);
	persist(&store, &txn.take_pending());
	let mut scans = ForgetScans::default();
	while let Some(asked) = scans.request(&store, &[OP]).unwrap() {
		let page = store
			.group_pages(OP, &asked.groups, RowLimit::new(NonZeroU64::MAX), KeyspaceMask::all())
			.unwrap();
		scans.accept(ForgetScanned {
			operator: OP,
			whole: asked.groups,
			rows: page.items,
		});
		scans.apply(txn).unwrap();
		persist(&store, &txn.take_pending());
	}
	emitted
}

#[test]
fn a_managed_write_arms_at_the_next_tenth_of_a_second_after_forget_never_earlier() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();

	write_at(&mut txn, 9_999, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 10_000, span, &managed_key(group(2))).unwrap();

	assert_eq!(forget_pass_timers(&mut txn), vec![12_000], "9.999s + 2s + 1ms is exactly 12s, the earliest due");
	assert_eq!(due_entries(&mut txn), 2);

	fire(&mut operator, &mut txn, TimerKind::ForgetPass, 12_000);

	assert_eq!(forget_pass_timers(&mut txn), vec![12_100], "10s + 2s + 1ms rounds up to 12.1s, armed next");
}

#[test]
fn writes_in_one_bucket_share_one_timer_and_one_due_entry_per_group() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let span = Some(secs(2));

	write_at(&mut txn, 10_010, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 10_090, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 10_050, span, &managed_key(group(2))).unwrap();

	assert_eq!(forget_pass_timers(&mut txn), vec![12_100]);
	assert_eq!(due_entries(&mut txn), 2, "one due entry per group per bucket");
}

#[test]
fn a_rewrite_inside_the_forget_moves_the_groups_due_entry_to_the_last_write() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();

	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 12_000, span, &managed_key(group(1))).unwrap();

	assert_eq!(due_entries(&mut txn), 1, "the rewrite replaces the first due entry instead of adding one");
	assert_eq!(latest_entries(&mut txn), 1);

	fire_and_free(&engine, &mut operator, &mut txn, 13_000);

	assert_eq!(
		keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED),
		1,
		"the first write's due must not free the rewritten group"
	);

	fire_and_free(&engine, &mut operator, &mut txn, 15_000);

	assert_eq!(keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED), 0, "the rewrite's due frees the group");
	assert_eq!(due_entries(&mut txn), 0);
	assert_eq!(latest_entries(&mut txn), 0, "a freed group leaves no latest entry behind");
}

#[test]
fn a_late_write_never_moves_a_groups_forget_pass_earlier() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();

	write_at(&mut txn, 12_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();

	assert_eq!(due_entries(&mut txn), 1, "the late write keeps one due entry for the group");
	assert_eq!(latest_entries(&mut txn), 1);

	fire_and_free(&engine, &mut operator, &mut txn, 13_000);

	assert_eq!(
		keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED),
		1,
		"the late write's due must not free the group the newer write keeps"
	);

	fire_and_free(&engine, &mut operator, &mut txn, 15_000);

	assert_eq!(keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED), 0, "the newer write's due frees the group");
	assert_eq!(due_entries(&mut txn), 0);
	assert_eq!(latest_entries(&mut txn), 0);
}

#[test]
fn root_and_unmanaged_writes_arm_nothing() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let span = Some(secs(2));
	let unmanaged: GroupStateKey = unmanaged_key_in(group(1), b"k").expect("a fixture id fits the keyspace").into();

	write_at(&mut txn, 10_000, span, &managed_key(GroupId::ROOT)).unwrap();
	write_at(&mut txn, 10_000, span, &unmanaged).unwrap();

	assert!(forget_pass_timers(&mut txn).is_empty());
	assert_eq!(due_entries(&mut txn), 0);
}

#[test]
fn a_managed_write_without_a_forget_fails() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);

	let err = write_at(&mut txn, 10_000, None, &managed_key(group(1))).expect_err("a managed write needs a forget");

	assert!(err.to_string().contains("no forget"), "got: {err}");
}

#[test]
fn a_windowed_apply_with_only_a_drop_has_no_forget_and_its_managed_write_fails() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(secs(60)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(secs(10))),
		forget: None,
	};

	let forget = engine_forget(&with);
	assert_eq!(forget, None, "a drop alone must never become a forget line");

	let err = write_at(&mut txn, 10_000, forget, &managed_key(group(1)))
		.expect_err("a managed write under a drop alone needs a forget");
	assert!(err.to_string().contains("no forget"), "got: {err}");
}

#[test]
fn a_forget_pass_fire_frees_the_groups_due_by_it_and_keeps_the_rest() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, guest_timers) = managed(2);
	let span = operator.forget();

	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 11_500, span, &managed_key(group(2))).unwrap();
	write_at(&mut txn, 10_000, span, &managed_key(GroupId::ROOT)).unwrap();

	let emitted = fire_and_free(&engine, &mut operator, &mut txn, 13_000);

	assert!(emitted.is_none(), "a forget pass fire emits nothing");
	assert_eq!(keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED), 0, "group 1 was due at 13s");
	assert_eq!(keys(&mut txn, group(2), KeyspaceId::CUSTOM_MANAGED), 1, "group 2 is due at 13.6s");
	assert_eq!(keys(&mut txn, GroupId::ROOT, KeyspaceId::CUSTOM_MANAGED), 1, "ROOT is never freed");
	assert_eq!(due_entries(&mut txn), 1, "only group 2's entry is left");
	assert_eq!(guest_timers.load(Ordering::SeqCst), 0, "the guest never sees a forget pass fire");
}

#[test]
fn a_capped_forget_pass_fire_arms_a_retry_that_frees_the_rest() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();
	for n in 1..=257 {
		write_at(&mut txn, 10_000, span, &managed_key(group(n))).unwrap();
	}

	fire_and_free(&engine, &mut operator, &mut txn, 13_000);

	assert_eq!(due_entries(&mut txn), 1, "one fire frees at most 256 groups");
	assert_eq!(
		forget_pass_timers(&mut txn),
		vec![13_001],
		"the capped fire moves its one timer to the retry 1ms later"
	);

	fire_and_free(&engine, &mut operator, &mut txn, 13_001);

	assert_eq!(due_entries(&mut txn), 0);
	assert_eq!((1..=257).map(|n| keys(&mut txn, group(n), KeyspaceId::CUSTOM_MANAGED)).sum::<usize>(), 0);
	assert_eq!(forget_pass_timers(&mut txn), vec![13_001], "a fire that finishes arms nothing new");
}

#[test]
fn each_group_is_forgotten_at_its_own_due_through_one_timer() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();

	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 12_500, span, &managed_key(group(2))).unwrap();

	assert_eq!(forget_pass_timers(&mut txn), vec![12_100], "one timer, at the earliest due");

	fire_and_free(&engine, &mut operator, &mut txn, 13_000);

	assert_eq!(keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED), 0, "group 1 was due at 13s");
	assert_eq!(keys(&mut txn, group(2), KeyspaceId::CUSTOM_MANAGED), 1, "group 2 is due at 14.6s");
	assert_eq!(forget_pass_timers(&mut txn), vec![14_600], "the fire re-arms the next earliest due");

	fire_and_free(&engine, &mut operator, &mut txn, 15_000);

	assert_eq!(keys(&mut txn, group(2), KeyspaceId::CUSTOM_MANAGED), 0, "group 2 is forgotten at its due");
	assert_eq!(due_entries(&mut txn), 0);
}

fn queued_dues(txn: &mut DeferredTransaction) -> Vec<(DateTime, GroupId)> {
	txn.operator_queue_peek(OP, KeyspaceId::OPERATOR_QUEUE_CUSTOM_MANAGED_DUE, Bound::Unbounded, usize::MAX)
		.into_iter()
		.map(|(key, _)| {
			let due = CustomManagedDueKey::from_suffix_bytes(key.as_slice())
				.expect("a managed due key decodes");
			(DateTime::from_order(due.threshold.0), due.group.0)
		})
		.collect()
}

fn latest(txn: &mut DeferredTransaction, group: GroupId) -> Option<DateTime> {
	TxnHostContext::with_forget(txn, OP, None)
		.state_get(from_ref(&managed_latest_key(group)))
		.unwrap()
		.pop()
		.flatten()
		.map(|row| decode::<DateTime>(&row).unwrap())
}

fn armed_forget_pass(txn: &mut DeferredTransaction) -> Option<DateTime> {
	TimerWheel::armed(OP, txn, TimerKind::ForgetPass, &EncodedKey::new(Vec::new())).unwrap()
}

fn move_forget_pass(txn: &mut DeferredTransaction, millis: i64) {
	TimerWheel::arm(
		OP,
		txn,
		&Timer {
			due: DateTime::from_millis(millis),
			kind: TimerKind::ForgetPass,
			key: EncodedKey::new(Vec::new()),
		},
	)
	.unwrap();
}

#[test]
fn arming_a_group_twice_leaves_one_due_row_at_the_later_due_and_latest_names_it() {
	// Without the remove of the old due the queue keeps a second row that frees the rewritten group at the stale
	// due.
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let span = Some(secs(2));

	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 12_000, span, &managed_key(group(1))).unwrap();

	assert_eq!(queued_dues(&mut txn), vec![(DateTime::from_millis(14_100), group(1))]);
	assert_eq!(latest(&mut txn, group(1)), Some(DateTime::from_millis(14_100)), "latest must name the one due row");
}

#[test]
fn one_write_over_many_groups_gives_each_group_one_due_row_and_moves_only_the_group_armed_before() {
	// Without a remove for the one group armed before, its stale due row stays queued and frees the rewritten group
	// early.
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (operator, _) = managed(2);
	let span = operator.forget();
	let groups = [group(1), group(2), group(3)];
	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();

	write_many_at(&mut txn, 12_000, span, &groups.map(managed_key)).unwrap();

	let dues = queued_dues(&mut txn);
	assert_eq!(dues.len(), 3, "one due row per group, and none left at the due of the first write");
	for group in groups {
		assert!(
			dues.contains(&(DateTime::from_millis(14_100), group)),
			"every group written at 12s must be due at the same later instant"
		);
		assert_eq!(
			latest(&mut txn, group),
			Some(DateTime::from_millis(14_100)),
			"latest must name the one due row"
		);
	}
	assert_eq!(forget_pass_timers(&mut txn), vec![14_100], "the armed timer must follow the moved due");
}

#[test]
fn a_fire_pops_dues_through_its_own_in_due_order_up_to_the_batch() {
	// A pop that takes late dues first or stops below the fired due leaves group 1 or every group of the fired due
	// queued.
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();
	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	for n in 2..=257 {
		write_at(&mut txn, 11_000, span, &managed_key(group(n))).unwrap();
	}

	fire_and_free(&engine, &mut operator, &mut txn, 14_000);

	assert_eq!(keys(&mut txn, group(1), KeyspaceId::CUSTOM_MANAGED), 0, "the earliest due pops first");
	let left = queued_dues(&mut txn);
	assert_eq!(left.len(), 1, "one fire pops exactly one batch of 256 dues");
	assert_eq!(left[0].0, DateTime::from_millis(13_100));
	assert_eq!(
		latest(&mut txn, left[0].1),
		Some(DateTime::from_millis(13_100)),
		"the unpopped group keeps its latest"
	);
	assert_eq!(latest(&mut txn, group(1)), None, "a popped group leaves no latest behind");
	assert_eq!(armed_forget_pass(&mut txn), Some(DateTime::from_millis(14_001)), "a full batch retries 1ms later");
}

#[test]
fn a_fire_that_pops_less_than_a_batch_rearms_exactly_at_the_next_standing_due() {
	// Arming past the next standing due lets that group outlive its forget; arming before it fires a pass for
	// nothing.
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, _) = managed(2);
	let span = operator.forget();
	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 12_000, span, &managed_key(group(2))).unwrap();

	fire(&mut operator, &mut txn, TimerKind::ForgetPass, 13_000);

	assert_eq!(queued_dues(&mut txn), vec![(DateTime::from_millis(14_100), group(2))]);
	assert_eq!(armed_forget_pass(&mut txn), Some(DateTime::from_millis(14_100)));
}

#[test]
fn a_moved_armed_due_rearms_at_the_groups_new_due() {
	// The armed timer named the group's old due; keeping it fires a pass that finds nothing due.
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let span = Some(secs(2));
	write_at(&mut txn, 12_000, span, &managed_key(group(1))).unwrap();
	assert_eq!(armed_forget_pass(&mut txn), Some(DateTime::from_millis(14_100)));

	write_at(&mut txn, 14_000, span, &managed_key(group(1))).unwrap();

	assert_eq!(queued_dues(&mut txn), vec![(DateTime::from_millis(16_100), group(1))]);
	assert_eq!(armed_forget_pass(&mut txn), Some(DateTime::from_millis(16_100)));
}

#[test]
fn a_moved_armed_due_rearms_at_the_first_due_from_the_armed_one_past_a_lower_queued_due() {
	// The re-arm must read the queue from the armed due on; a due below it belongs to the retry the timer already
	// owes.
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let span = Some(secs(2));
	write_at(&mut txn, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut txn, 12_000, span, &managed_key(group(2))).unwrap();
	move_forget_pass(&mut txn, 14_100);

	write_at(&mut txn, 14_000, span, &managed_key(group(2))).unwrap();

	assert_eq!(
		queued_dues(&mut txn),
		vec![(DateTime::from_millis(12_100), group(1)), (DateTime::from_millis(16_100), group(2))]
	);
	assert_eq!(armed_forget_pass(&mut txn), Some(DateTime::from_millis(16_100)));
}

#[test]
fn a_dropped_txn_leaves_the_committed_due_rows_and_latest_unchanged() {
	// The pop runs before the forget work, so a failed fire must lose nothing once its txn is dropped.
	let engine = TestEngine::new();
	let (mut operator, _) = managed(2);
	let span = operator.forget();
	let mut first = forget_pass_txn(&engine);
	write_at(&mut first, 10_000, span, &managed_key(group(1))).unwrap();
	write_at(&mut first, 12_000, span, &managed_key(group(2))).unwrap();
	persist(&engine.inner().operator_state(), &first.take_pending());

	let mut dropped = forget_pass_txn(&engine);
	write_at(&mut dropped, 14_000, span, &managed_key(group(1))).unwrap();
	fire(&mut operator, &mut dropped, TimerKind::ForgetPass, 15_000);
	drop(dropped);

	let mut txn = forget_pass_txn(&engine);
	assert_eq!(
		queued_dues(&mut txn),
		vec![(DateTime::from_millis(12_100), group(1)), (DateTime::from_millis(14_100), group(2))]
	);
	assert_eq!(latest(&mut txn, group(1)), Some(DateTime::from_millis(12_100)));
	assert_eq!(latest(&mut txn, group(2)), Some(DateTime::from_millis(14_100)));
	assert_eq!(armed_forget_pass(&mut txn), Some(DateTime::from_millis(12_100)));
}

#[test]
fn other_timer_kinds_still_reach_the_guest() {
	let engine = TestEngine::new();
	let mut txn = forget_pass_txn(&engine);
	let (mut operator, guest_timers) = managed(2);

	fire(&mut operator, &mut txn, TimerKind::Seal, 13_000);
	fire(&mut operator, &mut txn, TimerKind::Tick, 13_000);

	assert_eq!(guest_timers.load(Ordering::SeqCst), 2);
}

use std::iter::empty;

use reifydb_value::value::{
	dictionary::DictionaryId,
	value_type::{field::FieldType, scalar::ScalarType, type_spec::TypeSpec},
};

fn mint_ids() -> ValueType {
	ValueType::DictionaryId(ScalarType::Utf8)
}

fn dictionary_field(dictionary: DictionaryId) -> FieldType {
	FieldType {
		value_type: mint_ids(),
		optional: false,
		bytes_max: None,
		dictionary_id: Some(dictionary),
		sumtype: None,
		none_only: false,
	}
}

fn parent(dictionaries: &[DictionaryId]) -> Option<RowLayout> {
	let fields: Vec<(String, FieldType)> = dictionaries
		.iter()
		.enumerate()
		.map(|(index, dictionary)| (format!("in{index}"), dictionary_field(*dictionary)))
		.chain([("amount".to_string(), FieldType::from(ValueType::Uint64))])
		.collect();
	Some(RowLayout::overlay(fields).unwrap())
}

fn declared() -> Option<RowLayout> {
	let id = TypeConstraint::of(mint_ids());
	let maybe = TypeConstraint::optional_of(mint_ids());
	let n = TypeConstraint::of(ValueType::Uint64);
	declared_layout([("base", &id), ("quote", &maybe), ("n", &n)]).unwrap()
}

fn shape(schema: Option<RowLayout>) -> Vec<(String, FieldType)> {
	schema.expect("a schema")
		.columns()
		.iter()
		.map(|column| (column.name.clone(), column.field_type.clone()))
		.collect()
}

fn dictionaries(schema: Option<RowLayout>) -> Vec<(String, Option<DictionaryId>)> {
	shape(schema).into_iter().map(|(name, field)| (name, field.dictionary_id)).collect()
}

#[test]
fn an_apply_that_declares_nothing_keeps_its_parent_schema() {
	assert_eq!(output_layout_of(parent(&[MINTS]), None, &[]).unwrap(), parent(&[MINTS]));
	assert_eq!(declared_layout(empty()).unwrap(), None);
}

#[test]
fn a_declared_id_takes_the_one_dictionary_its_input_ids_share() {
	let out = output_layout_of(parent(&[MINTS, MINTS]), declared(), &[]).unwrap();
	assert_eq!(
		dictionaries(out.clone()),
		vec![("base".into(), Some(MINTS)), ("quote".into(), Some(MINTS)), ("n".into(), None)]
	);
	let types: Vec<_> = shape(out)
		.into_iter()
		.map(|(_, field)| TypeSpec {
			value_type: field.value_type,
			optional: field.optional,
		})
		.collect();
	assert_eq!(
		types,
		vec![TypeSpec::bare(mint_ids()), TypeSpec::optional(mint_ids()), TypeSpec::bare(ValueType::Uint64)],
		"the declared types, optionality included, are what the apply emits"
	);
}

#[test]
fn a_declared_id_stays_untagged_when_its_input_has_no_single_dictionary() {
	let untagged = vec![("base".into(), None), ("quote".into(), None), ("n".into(), None)];
	assert_eq!(dictionaries(output_layout_of(parent(&[MINTS, OTHER]), declared(), &[]).unwrap()), untagged);
	assert_eq!(dictionaries(output_layout_of(parent(&[]), declared(), &[]).unwrap()), untagged);
	assert_eq!(dictionaries(output_layout_of(None, declared(), &[]).unwrap()), untagged);
}

#[test]
fn a_declared_id_that_already_names_a_dictionary_keeps_it() {
	let declared = Some(RowLayout::overlay([("base".to_string(), dictionary_field(OTHER))]).unwrap());
	assert_eq!(
		dictionaries(output_layout_of(parent(&[MINTS]), declared, &[]).unwrap()),
		vec![("base".into(), Some(OTHER))]
	);
}

#[test]
fn a_declared_id_that_names_its_input_takes_that_inputs_dictionary_among_several() {
	// Without the named input, a parent with two dictionaries leaves the mint columns untagged.
	let sources = [("base".to_string(), "in1".to_string()), ("quote".to_string(), "in0".to_string())];
	assert_eq!(
		dictionaries(output_layout_of(parent(&[MINTS, OTHER]), declared(), &sources).unwrap()),
		vec![("base".into(), Some(OTHER)), ("quote".into(), Some(MINTS)), ("n".into(), None)]
	);
}

#[test]
fn a_declared_id_that_names_a_missing_or_untagged_input_is_an_error() {
	// A misnamed input must fail registration, never fall back to an untagged or guessed dictionary.
	let missing = [("base".to_string(), "nope".to_string())];
	assert!(output_layout_of(parent(&[MINTS]), declared(), &missing).is_err());
	let untagged = [("base".to_string(), "amount".to_string())];
	assert!(output_layout_of(parent(&[MINTS]), declared(), &untagged).is_err());
	assert!(output_layout_of(None, declared(), &missing).is_err());
}

#[test]
fn a_declared_id_whose_decoded_type_differs_from_its_bound_dictionary_is_an_error() {
	// Binding int64 ids to a utf8 dictionary would make every emitted id decode as the wrong type.
	let id = TypeConstraint::of(ValueType::DictionaryId(ScalarType::Int64));
	let declared = declared_layout([("base", &id)]).unwrap();
	assert!(output_layout_of(parent(&[MINTS]), declared.clone(), &[]).is_err(), "the single-dictionary fallback");
	let sources = [("base".to_string(), "in0".to_string())];
	assert!(output_layout_of(parent(&[MINTS]), declared, &sources).is_err(), "the named input");
}

use std::sync::Mutex;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::{common::ChangeVersion, interface::change::Diff, metrics::heap::DropCounts};
use reifydb_testing::flow::rows::{layout_of, row_values, rows_of};
use reifydb_value::{
	factory::time::at_millis,
	value::{Value, system_columns::SystemColumn},
};

#[derive(Default)]
struct Seen {
	calls: usize,
	diffs: Vec<Diff>,
}

struct Recorder {
	seen: Arc<Mutex<Seen>>,
}

impl HostOperator for Recorder {
	fn id(&self) -> OperatorId {
		OP
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		let mut seen = self.seen.lock().unwrap();
		seen.calls += 1;
		seen.diffs.extend(change.diffs.iter().cloned());
		Ok(OperatorOutput::all(Vec::new(), change.changed_at))
	}
}

fn recorder(with: ApplyWith) -> (ApplyOperator, Arc<Mutex<Seen>>) {
	let seen = Arc::new(Mutex::new(Seen::default()));
	let inner = Recorder {
		seen: Arc::clone(&seen),
	};
	(
		ApplyOperator::new(None, OP, Box::new(inner), &with)
			.unwrap()
			.with_input_layout(Some(rows_layout_of(TypeSpec::bare(ValueType::DateTime)))),
		seen,
	)
}

struct Reporter {
	drops: DropCounts,
}

impl HostOperator for Reporter {
	fn id(&self) -> OperatorId {
		OP
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		OperatorCapability::STANDARD
	}

	fn apply(&mut self, _host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		Ok(OperatorOutput::all(Vec::new(), change.changed_at))
	}

	fn sample(&self) -> Option<OperatorSample> {
		Some(OperatorSample::default().with_drops(self.drops))
	}
}

fn reporter(with: ApplyWith, drops: DropCounts) -> ApplyOperator {
	ApplyOperator::new(
		None,
		OP,
		Box::new(Reporter {
			drops,
		}),
		&with,
	)
	.unwrap()
	.with_input_layout(Some(rows_layout_of(TypeSpec::bare(ValueType::DateTime))))
}

fn drop_span(seconds: u64) -> ApplyWith {
	ApplyWith {
		drop: Some(WithSpan::Duration(secs(seconds))),
		..ApplyWith::default()
	}
}

fn seal_txn(engine: &TestEngine, watermark_millis: i64) -> DeferredTransaction {
	let mut txn = engine.flow_txn().at(CommitVersion(7)).deferred();
	txn.set_flow_watermark(at_millis(watermark_millis));
	txn
}

fn rows_layout_of(time: TypeSpec) -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), time),
	])
}

fn rows(keys: &[i32], times: &[Option<i64>]) -> Vec<Row> {
	let layout = rows_layout_of(TypeSpec {
		value_type: ValueType::DateTime,
		optional: times.iter().any(Option::is_none),
	});
	let rows = keys
		.iter()
		.zip(times)
		.map(|(k, time)| {
			vec![
				("k", Value::Int32(*k)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*k as u64)),
				(
					SystemColumn::Time.name(),
					match time {
						Some(millis) => Value::DateTime(at_millis(*millis)),
						None => Value::None {
							inner: ValueType::DateTime,
						},
					},
				),
			]
		})
		.collect();
	rows_of(&layout, rows)
}

fn version() -> ChangeVersion {
	ChangeVersion::from(CommitVersion(7))
}

fn try_apply(op: &mut ApplyOperator, txn: &mut DeferredTransaction, change: Change) -> Result<(), ValueError> {
	let mut host = TxnHostContext::with_forget(txn, OP, op.forget());
	op.apply(&mut host, change).map(|_| ())
}

fn apply(op: &mut ApplyOperator, txn: &mut DeferredTransaction, diffs: Vec<Diff>) {
	let mut host = TxnHostContext::with_forget(txn, OP, op.forget());
	let change = Change::from_flow(OperatorId(1_000), ChangeVersion::from(CommitVersion(7)), diffs, at_millis(0));
	op.apply(&mut host, change).unwrap();
}

fn keys_seen(seen: &Arc<Mutex<Seen>>) -> Vec<i32> {
	let seen = seen.lock().unwrap();
	let layout = rows_layout_of(TypeSpec::bare(ValueType::DateTime));
	let mut keys = Vec::new();
	for diff in &seen.diffs {
		let batch = match diff {
			Diff::Insert {
				post,
				..
			} => post,
			Diff::Update {
				post,
				..
			} => post,
			Diff::Remove {
				pre,
				..
			} => pre,
		};
		keys.extend(row_values(&layout, batch, "k").into_iter().map(|value| match value {
			Value::Int32(k) => k,
			other => panic!("a key must be an int32, got {other:?}"),
		}));
	}
	keys
}

#[test]
fn an_insert_past_the_seal_never_reaches_the_guest() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(drop_span(10));

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1], &[Some(5_000)]))]);

	assert_eq!(seen.lock().unwrap().calls, 0, "a change emptied by the seal must not call the guest");
	assert_eq!(op.sealed_inserts.total(), 1);
}

#[test]
fn a_forget_alone_drops_input_and_holds_output_by_the_forget() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(ApplyWith {
		forget: Some(secs(10)),
		..ApplyWith::default()
	});

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1, 2], &[Some(19_999), Some(20_000)]))]);

	assert_eq!(keys_seen(&seen), vec![2]);
	assert_eq!(op.sealed_inserts.total(), 1);
	assert_eq!(op.seal_span(), Some(secs(10)));
	assert_eq!(op.forget(), Some(secs(10)));
}

#[test]
fn a_drop_below_the_forget_cuts_and_holds_by_the_drop_and_forgets_by_the_forget() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(ApplyWith {
		drop: Some(WithSpan::Duration(secs(10))),
		forget: Some(secs(3_600)),
		..ApplyWith::default()
	});

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1, 2], &[Some(19_999), Some(20_000)]))]);

	assert_eq!(keys_seen(&seen), vec![2]);
	assert_eq!(op.sealed_inserts.total(), 1);
	assert_eq!(op.seal_span(), Some(secs(10)));
	assert_eq!(op.forget(), Some(secs(3_600)));
}

#[test]
fn a_drop_alone_cuts_and_holds_by_the_drop_and_forgets_nothing() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(drop_span(10));

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1, 2], &[Some(19_999), Some(20_000)]))]);

	assert_eq!(keys_seen(&seen), vec![2]);
	assert_eq!(op.sealed_inserts.total(), 1);
	assert_eq!(op.seal_span(), Some(secs(10)));
	assert_eq!(op.forget(), None);
}

#[test]
fn a_zero_drop_drops_every_late_row_and_keeps_the_watermark_instant() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(drop_span(0));

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1, 2], &[Some(29_999), Some(30_000)]))]);

	assert_eq!(keys_seen(&seen), vec![2]);
	assert_eq!(op.sealed_inserts.total(), 1);
}

#[test]
fn an_untimed_row_from_an_operator_is_an_error_naming_that_operator_and_the_row() {
	// An untimed input row must fail loud and blame its sender, never be kept as if it were inside the seal.
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(drop_span(10));
	let diffs = vec![Diff::insert(rows(&[1, 2, 3], &[Some(5_000), Some(25_000), None]))];

	let err = try_apply(&mut op, &mut txn, Change::from_flow(OperatorId(1_000), version(), diffs, at_millis(0)))
		.expect_err("an untimed input row must be refused");

	assert_eq!(err.code, "FLOW_103", "expected FLOW_103, got {:?}: {}", err.code, err.message);
	assert!(
		err.message.contains("operator 1000") && err.message.contains("row 3 "),
		"the error must name the sender and the untimed row: {}",
		err.message
	);
	assert!(seen.lock().unwrap().diffs.is_empty(), "no row may reach the inner operator once one is refused");
}

#[test]
fn an_untimed_row_from_a_source_is_an_internal_error_naming_the_source() {
	// A stored row always carries #time, so an untimed one from a source is a storage bug, not an operator bug.
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, _) = recorder(drop_span(10));
	let diffs = vec![Diff::insert(rows(&[1], &[None]))];
	let source = ObjectId::Table(TableId::persistent(9));

	let err = try_apply(&mut op, &mut txn, Change::from_object(source, version(), diffs, at_millis(0)))
		.expect_err("an untimed source row must be refused");

	assert_eq!(err.code, "INTERNAL_ERROR", "got {:?}: {}", err.code, err.message);
	assert!(err.message.contains(&format!("{source:?}")), "the error must name the source: {}", err.message);
}

#[test]
fn a_batch_without_a_time_column_is_an_error_naming_the_sender() {
	// Without this a batch that lost its #time column entirely would pass the seal unchecked.
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
	]);
	let inner = Recorder {
		seen: Arc::new(Mutex::new(Seen::default())),
	};
	let mut op = ApplyOperator::new(None, OP, Box::new(inner), &drop_span(10))
		.unwrap()
		.with_input_layout(Some(layout.clone()));
	let timeless = rows_of(
		&layout,
		vec![vec![("k", Value::Int32(4)), (SystemColumn::RowNumbers.name(), Value::Uint64(4))]],
	);

	let err = try_apply(
		&mut op,
		&mut txn,
		Change::from_flow(OperatorId(1_000), version(), vec![Diff::insert(timeless)], at_millis(0)),
	)
	.expect_err("a batch without #time must be refused");

	assert_eq!(err.code, "FLOW_103", "expected FLOW_103, got {:?}: {}", err.code, err.message);
	assert!(
		err.message.contains("operator 1000") && err.message.contains("row 4 "),
		"the error must name the sender and the first row: {}",
		err.message
	);
}

#[test]
fn each_seal_reason_counts_only_its_own_kind() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, seen) = recorder(drop_span(10));
	let old = rows(&[1], &[Some(5_000)]);

	apply(
		&mut op,
		&mut txn,
		vec![
			Diff::insert(rows(&[2, 3], &[Some(1_000), Some(2_000)])),
			Diff::update(old.clone(), old.clone()),
			Diff::remove(old),
		],
	);

	assert_eq!(seen.lock().unwrap().calls, 0);
	assert_eq!(op.sealed_inserts.total(), 2);
	assert_eq!(op.sealed_updates.total(), 1);
	assert_eq!(op.sealed_removes.total(), 1);
}

#[test]
fn the_apply_sample_reports_its_seal_drops_by_reason() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let (mut op, _) = recorder(drop_span(10));
	let old = rows(&[1], &[Some(5_000)]);

	apply(
		&mut op,
		&mut txn,
		vec![
			Diff::insert(rows(&[2, 3], &[Some(1_000), Some(2_000)])),
			Diff::update(old.clone(), old),
			Diff::remove(rows(&[1, 4, 5], &[Some(5_000), Some(5_000), Some(5_000)])),
		],
	);

	assert_eq!(
		op.sample().expect("the operator reports a sample").drops,
		DropCounts {
			inserts_past_seal: Some(2),
			updates_past_seal: Some(1),
			removes_past_seal: Some(3),
			..DropCounts::default()
		},
		"the sample must carry each seal count under its own reason"
	);
}

#[test]
fn a_windowed_apply_leaves_the_seal_to_its_window() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 12_100);
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Session {
				gap: Duration::from_milliseconds_const(1_000),
			},
			None,
		),
		..ApplyWith::default()
	};
	let (mut op, seen) = recorder(with);

	apply(&mut op, &mut txn, vec![Diff::remove(rows(&[2], &[Some(10_800)]))]);

	assert_eq!(keys_seen(&seen), vec![2], "the remove of a row in a session open until 12.6s must reach the guest");
}

#[test]
fn an_apply_with_a_forget_and_no_drop_drops_by_its_forget() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let with = ApplyWith {
		forget: Some(secs(10)),
		..ApplyWith::default()
	};
	let (mut op, seen) = recorder(with);

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1, 2], &[Some(5_000), Some(25_000)]))]);

	assert_eq!(keys_seen(&seen), vec![2]);
}

#[test]
fn a_slot_window_with_a_forget_drops_nothing() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 30_000);
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		forget: Some(secs(10)),
		..ApplyWith::default()
	};
	let (mut op, seen) = recorder(with);

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1], &[Some(5_000)]))]);

	assert_eq!(keys_seen(&seen), vec![1]);
}

#[test]
fn an_apply_without_a_seal_reports_no_seal_drop_reasons() {
	let (op, _) = recorder(ApplyWith::default());

	assert_eq!(op.sample().expect("an apply reports a sample").drops, DropCounts::default());
}

#[test]
fn a_windowed_apply_keeps_the_drops_its_operator_reports() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		..ApplyWith::default()
	};
	let reported = DropCounts {
		rows_in_sealed_windows: Some(7),
		refused_session_rows: Some(0),
		changes_past_immutable: Some(2),
		..DropCounts::default()
	};
	let op = reporter(with, reported);

	assert_eq!(
		op.sample().expect("an apply reports a sample").drops,
		reported,
		"the sample must carry exactly the reasons the operator reported"
	);
}

#[test]
fn an_apply_with_a_seal_reports_its_own_drops_next_to_those_of_its_operator() {
	let op = reporter(
		drop_span(10),
		DropCounts {
			rows_in_sealed_windows: Some(7),
			..DropCounts::default()
		},
	);

	assert_eq!(
		op.sample().expect("an apply reports a sample").drops,
		DropCounts {
			inserts_past_seal: Some(0),
			updates_past_seal: Some(0),
			removes_past_seal: Some(0),
			rows_in_sealed_windows: Some(7),
			..DropCounts::default()
		}
	);
}

#[test]
#[should_panic(expected = "dropped_inserts_past_seal")]
fn a_drop_reason_reported_by_both_the_host_and_its_operator_panics() {
	let op = reporter(
		drop_span(10),
		DropCounts {
			inserts_past_seal: Some(1),
			..DropCounts::default()
		},
	);

	let _ = op.sample();
}

#[test]
fn an_apply_without_drop_or_forget_keeps_an_old_row() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 9_000_000);
	let (mut op, seen) = recorder(ApplyWith::default());

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1], &[Some(1_000)]))]);

	assert_eq!(keys_seen(&seen), vec![1]);
}

#[test]
fn a_forget_pass_keeps_the_seal_when_the_flow_watermark_falls_back() {
	let engine = TestEngine::new();
	let mut txn = seal_txn(&engine, 40_000);
	let (mut op, seen) = recorder(drop_span(10));
	{
		let mut host = TxnHostContext::with_forget(&mut txn, OP, op.forget());
		op.on_timer(
			&mut host,
			Timer {
				due: at_millis(40_000),
				kind: TimerKind::ForgetPass,
				key: EncodedKey::new(Vec::new()),
			},
		)
		.unwrap();
	}
	txn.set_flow_watermark(at_millis(20_000));

	apply(&mut op, &mut txn, vec![Diff::insert(rows(&[1, 2], &[Some(25_000), Some(35_000)]))]);

	assert_eq!(keys_seen(&seen), vec![2]);
}
