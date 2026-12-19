// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	factory::time::at_millis,
	fragment::Fragment,
	value::{
		Value,
		duration::Duration,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{
	operator::state::seal::rule::{SealRule, is_sealed, output_watermark},
	window::coord::ByDateTime,
};

const SIZE_MS: u64 = 10_000;

#[test]
fn the_armed_seal_instant_reproduces_the_pre_timer_boundary() {
	let cutoff_ms = 19u64;
	let cutoff = Duration::from_milliseconds(cutoff_ms as i64).expect("representable span");
	let rule = SealRule::tumbling(cutoff, Duration::from_milliseconds_const(0));
	let last = 10u64;
	let order = |millis: u64| {
		at_millis(i64::try_from(millis).expect("test order offset fits in i64 milliseconds")).to_order()
	};
	let sealed = |wm: u64| rule.seal_instant_from_order(order(last)).at().to_order() <= order(wm);
	let pre_timer_gate = |wm: u64| wm.saturating_sub(last) > cutoff_ms;

	for wm in 0..100u64 {
		assert_eq!(
			sealed(wm),
			pre_timer_gate(wm),
			"timer seal diverges from the gate at operator watermark {wm}"
		);
	}
	assert!(!sealed(last + cutoff_ms), "operator watermark exactly cutoff past the last event is still mutable");
	assert!(sealed(last + cutoff_ms + 1), "one past the cutoff is sealed");
}

#[test]
fn output_watermark_goes_pre_epoch_for_young_watermarks() {
	let drop_span = Duration::from_milliseconds_const(10);

	assert_eq!(
		output_watermark(ByDateTime(at_millis(3)), drop_span),
		ByDateTime(at_millis(-7)),
		"young operator watermark minus drop is a real pre-epoch instant"
	);
	assert!(
		!is_sealed(ByDateTime(at_millis(0)), output_watermark(ByDateTime(at_millis(3)), drop_span)),
		"the epoch is still after a pre-epoch output watermark"
	);
	assert!(
		is_sealed(ByDateTime(at_millis(4)), output_watermark(ByDateTime(at_millis(20)), drop_span)),
		"anchor below operator watermark - drop is sealed"
	);
}

use std::sync::Arc;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, WindowKind, WindowSize},
	expression::{
		Expression,
		constant::ConstantExpression,
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		identifier::{ColumnIdentifier, ColumnObject},
	},
	key::operator::state::{KeyspaceId, group::GroupId},
	metrics::heap::DropCounts,
};
use reifydb_flow::context::FlowContext;
use reifydb_routine::function::in_process_functions_default;
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::value::{datetime::DateTime, value_type::field::FieldType};

use super::*;
use crate::{
	operator::{
		HostOperator, OperatorOutput,
		host::TxnHostContext,
		state::{
			forget_pass::enqueue,
			tests::{scan_operator, whole_keyspace},
		},
		window::operator::{WindowConfig, WindowOperator},
	},
	timer::Timer,
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		state::{StateExtension, StateRange},
		tests::FlowTxn,
	},
};

fn forget_pass_window(operator: u64) -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: None,
		operator: OperatorId(operator),
		kind: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_seconds(10).unwrap()),
		},
		group_by: Vec::new(),
		aggregations: Vec::new(),
		runtime_context: RuntimeContext::testing(0, 1),
		routines: Routines::empty(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the window operator must build")
}

fn txn_at(engine: &TestEngine, step: u64) -> DeferredTransaction {
	let mut txn = engine.flow_txn().at(CommitVersion(step)).deferred();
	txn.set_batch_time(Some(DateTime::from_nanos(i64::try_from(step).expect("test step fits in i64 nanoseconds"))));
	txn
}

#[test]
fn the_window_sample_carries_its_runner_drop_reasons() {
	let operator = forget_pass_window(1);

	assert_eq!(
		operator.sample().expect("a window reports a sample").drops,
		DropCounts {
			rows_in_sealed_windows: Some(0),
			refused_session_rows: Some(0),
			..DropCounts::default()
		}
	);
}

fn armed_timers(txn: &mut DeferredTransaction, operator: OperatorId) -> usize {
	txn.state_range(
		operator,
		StateRange::forward(whole_keyspace(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL), "test"),
	)
	.unwrap()
	.items
	.len()
}

fn fired() -> FiredAt {
	FiredAt::of(&Timer {
		due: at_millis(1_000),
		kind: TimerKind::ForgetPass,
		key: EncodedKey::new(Vec::new()),
	})
}

fn forget_pass_with_queued(groups: u128) -> usize {
	let engine = TestEngine::new();
	let mut operator = forget_pass_window(1);
	let id = operator.core.operator;
	let mut txn = txn_at(&engine, 100);
	{
		let mut host = TxnHostContext::new(&mut txn, id);
		for n in 0..groups {
			enqueue(&mut host, &[GroupId::hashed(Hash128(n + 1))]).unwrap();
		}
		forget_sealed_groups(&mut operator, &mut host, fired()).unwrap();
	}
	armed_timers(&mut txn, id)
}

#[test]
fn a_forget_pass_backlog_larger_than_one_budget_arms_another_forget_pass() {
	let budget = forget_pass_window(1).engine_config().due_batch() as u128;

	assert!(
		forget_pass_with_queued(budget + 5) > 0,
		"a queue deeper than one budget must leave a forget pass timer armed to finish it"
	);
}

#[test]
fn a_forget_pass_queue_that_empties_in_one_pass_arms_nothing_further() {
	assert_eq!(forget_pass_with_queued(2), 0, "a queue the pass drained to empty must not schedule another pass");
}

use std::{collections::HashMap, mem::take};

use reifydb_codec::row::{operator::state::decode, pod::EncodedPodRow};
use reifydb_core::{
	key::{any::TaggedKey, operator::keyspace::timer::TimerWheelKey},
	state::typed::SuffixBytes,
};

use crate::{
	operator::{
		aggregation::{
			accumulator::SlotContributions,
			core::tests::slot_row,
			engine::{EngineBuckets, slot_coord},
		},
		state::seal::coord::Coord,
	},
	window::{
		accumulator::{AccumulatorEvents, AccumulatorOp},
		driver::{route::Routed as DriverRouted, session::tracker_key, tumbling::finish_tumbling},
		engine::WindowReindex,
		span::WindowSpan,
	},
};

fn seal_arm_window() -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: None,
		operator: OperatorId(1),
		kind: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_milliseconds(SIZE_MS as i64).unwrap()),
		},
		group_by: Vec::new(),
		aggregations: Vec::new(),
		runtime_context: RuntimeContext::testing(0, 1),
		routines: Routines::empty(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the window operator must build")
}

fn seal_timers(txn: &mut DeferredTransaction, operator: OperatorId) -> Vec<DateTime> {
	txn.state_range(
		operator,
		StateRange::forward(whole_keyspace(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL), "test"),
	)
	.unwrap()
	.items
	.iter()
	.filter_map(|item| {
		let TaggedKey::OperatorState(decoded) = &item.key else {
			panic!("a wheel row must decode");
		};
		let suffix = TimerWheelKey::from_suffix_bytes(&decoded.suffix).expect("a wheel row must decode");
		(suffix.kind.0 == TimerKind::Seal).then_some(suffix.due.0)
	})
	.collect()
}

fn index_windows(operator: &mut WindowOperator, host: &mut dyn HostContext, starts: &[u64]) {
	let mut engines = take(operator.core.tumbling_engines());
	let windows: Vec<(Hash128, ByDateTime)> = starts
		.iter()
		.enumerate()
		.map(|(n, start_ms)| {
			let start = ByDateTime(at_millis(
				i64::try_from(*start_ms).expect("test window start fits in i64 milliseconds"),
			));
			(Hash128::from(n as u128), start)
		})
		.collect();
	let entries: Vec<WindowReindex<'_, Hash128, ByDateTime>> = windows
		.iter()
		.map(|(group, start)| WindowReindex {
			group,
			window_start: *start,
			id: GroupId::window(*group, start.to_order()),
			prior: None,
			new: Some(start.to_order()),
		})
		.collect();
	engines[0].reindex_windows(host, &entries).unwrap();
	*operator.core.tumbling_engines() = engines;
}

fn session_window() -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: None,
		operator: OperatorId(1),
		kind: WindowKind::Session {
			gap: Duration::from_milliseconds(1_000).unwrap(),
		},
		group_by: Vec::new(),
		aggregations: Vec::new(),
		runtime_context: RuntimeContext::testing(0, 1),
		routines: Routines::empty(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the session operator must build")
}

fn tracker_timer(hash: Hash128, due_ms: i64) -> Timer {
	Timer {
		due: at_millis(due_ms),
		kind: TimerKind::Seal,
		key: tracker_key(hash),
	}
}

fn at_flush_groups(txn: &mut DeferredTransaction, operator: OperatorId) -> usize {
	txn.pending().forgets().iter().filter(|(named, _)| *named == operator).count()
}

fn batched_groups(txn: &mut DeferredTransaction, operator: OperatorId) -> usize {
	txn.state_range(
		operator,
		StateRange::forward(whole_keyspace(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_FORGET_BATCH), "test"),
	)
	.unwrap()
	.items
	.iter()
	.map(|item| decode::<Vec<u8>>(&EncodedPodRow::from(item.bytes.clone())).unwrap().len() / GroupId::WIDTH)
	.sum()
}

fn forget_pass_timers(txn: &mut DeferredTransaction, operator: OperatorId) -> usize {
	txn.state_range(
		operator,
		StateRange::forward(whole_keyspace(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL), "test"),
	)
	.unwrap()
	.items
	.iter()
	.filter(|item| {
		let TaggedKey::OperatorState(decoded) = &item.key else {
			panic!("a wheel row must decode");
		};
		TimerWheelKey::from_suffix_bytes(&decoded.suffix).expect("a wheel row must decode").kind.0
			== TimerKind::ForgetPass
	})
	.count()
}

#[test]
fn a_closed_tumbling_window_is_left_for_the_flush_and_arms_no_forget_pass() {
	let engine = TestEngine::new();
	let mut operator = seal_arm_window();
	let id = operator.core.operator;
	let mut txn = txn_at(&engine, 100);
	let mut host = TxnHostContext::new(&mut txn, id);
	index_windows(&mut operator, &mut host, &[0, SIZE_MS]);

	seal_engine_windows(
		&mut operator,
		&mut host,
		FiredAt::of(&Timer {
			due: at_millis(1_000_000),
			kind: TimerKind::Seal,
			key: EncodedKey::new(Vec::new()),
		}),
	)
	.unwrap();
	drop(host);

	assert_eq!(
		at_flush_groups(&mut txn, id),
		2,
		"every closed window must be named in an at-flush row, or the flush never deletes it"
	);
	assert_eq!(forget_pass_timers(&mut txn, id), 0);
}

#[test]
fn a_closed_tumbling_window_is_named_for_the_flush_under_its_own_operator_and_group() {
	// A wrong group id leaves the closed window on disk and drops a live one in its place.
	let engine = TestEngine::new();
	let mut operator = seal_arm_window();
	let id = operator.core.operator;
	let mut txn = txn_at(&engine, 100);
	let mut host = TxnHostContext::new(&mut txn, id);
	index_windows(&mut operator, &mut host, &[0, SIZE_MS]);

	seal_engine_windows(
		&mut operator,
		&mut host,
		FiredAt::of(&Timer {
			due: at_millis(1_000_000),
			kind: TimerKind::Seal,
			key: EncodedKey::new(Vec::new()),
		}),
	)
	.unwrap();
	drop(host);

	let mut named = txn.pending().forgets().to_vec();
	named.sort();
	let mut expected = vec![
		(id, GroupId::window(Hash128::from(0u128), ByDateTime(at_millis(0)).to_order())),
		(id, GroupId::window(Hash128::from(1u128), ByDateTime(at_millis(SIZE_MS as i64)).to_order())),
	];
	expected.sort();
	assert_eq!(named, expected);
	assert!(
		named.iter().all(|(_, group)| !group.is_root()),
		"the root group holds the seal ledger, so it must never be named"
	);
}

#[test]
fn a_closed_session_still_forgets_inline_because_the_flush_cannot_reach_its_root_rows() {
	let engine = TestEngine::new();
	let mut operator = session_window();
	let id = operator.core.operator;
	let mut txn = txn_at(&engine, 100);
	let mut host = TxnHostContext::new(&mut txn, id);
	index_windows(&mut operator, &mut host, &[0, 1]);

	seal_session_engines(&mut operator, &mut host, &[tracker_timer(Hash128::from(1u128), 1_000_000)]).unwrap();
	drop(host);

	assert_eq!(batched_groups(&mut txn, id), 2, "precondition: both sessions must have closed");
	assert_eq!(at_flush_groups(&mut txn, id), 0, "a session must never carry the flush marker");
	assert_eq!(forget_pass_timers(&mut txn, id), 1, "the inline forget pass needs its timer");
}

#[test]
fn a_seal_run_closes_one_due_batch_of_windows_per_timer_it_carries() {
	let engine = TestEngine::new();
	let mut operator = session_window();
	let id = operator.core.operator;
	let mut txn = txn_at(&engine, 100);
	let due = operator.engine_config().due_batch() + 44;
	let starts: Vec<u64> = (0..due as u64).collect();
	let mut host = TxnHostContext::new(&mut txn, id);
	index_windows(&mut operator, &mut host, &starts);

	seal_session_engines(
		&mut operator,
		&mut host,
		&[tracker_timer(Hash128::from(1u128), 1_000_000), tracker_timer(Hash128::from(2u128), 1_000_000)],
	)
	.unwrap();

	drop(host);
	assert!(
		seal_timers(&mut txn, id).is_empty(),
		"a run of two timers must close two budgets of due windows in its one pass"
	);
}

fn accumulators(txn: &mut DeferredTransaction, operator: OperatorId, group: GroupId) -> usize {
	txn.state_range(operator, StateRange::forward(whole_keyspace(group, KeyspaceId::ACCUMULATOR), "test"))
		.unwrap()
		.items
		.len()
}

#[test]
fn a_window_that_nets_to_empty_in_one_batch_is_still_forgotten_once_it_seals() {
	let engine = TestEngine::new();
	let mut operator = seal_arm_window();
	let id = operator.core.operator;
	let hash = Hash128(7);
	let start = ByDateTime(at_millis(0));
	let span = WindowSpan {
		start,
		end: ByDateTime(at_millis(SIZE_MS as i64)),
	};
	let group = GroupId::window(hash, start.to_order());
	let mut txn = txn_at(&engine, 100);
	{
		let mut host = TxnHostContext::new(&mut txn, id);
		let mut events = AccumulatorEvents::<SlotContributions>::new();
		events.push(AccumulatorOp::Add, (slot_coord(start, 1), slot_row(Vec::new())));
		events.push(AccumulatorOp::Remove, (slot_coord(start, 1), slot_row(Vec::new())));
		let mut buckets = EngineBuckets::new();
		buckets.insert((hash, span), events);
		let routed = DriverRouted {
			buckets,
			arrival: vec![(hash, span)],
			window_max_coord: HashMap::from([((hash, span), start)]),
		};
		let mut engines = take(operator.core.tumbling_engines());
		let mut hooks =
			BuiltinHooks::new(&mut operator.core, &[], None, HashMap::from([(hash, Vec::new())]), start.0);
		let diffs = finish_tumbling(&mut engines[0], &mut host, routed, &mut hooks).unwrap();
		*operator.core.tumbling_engines() = engines;
		assert!(diffs.is_empty(), "precondition: a window that nets to empty publishes nothing");
	}
	assert_eq!(accumulators(&mut txn, id, group), 1, "precondition: the empty accumulator is stored");

	let seal = FiredAt::of(&Timer {
		due: at_millis(SIZE_MS as i64 + 1),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	});
	{
		let mut host = TxnHostContext::new(&mut txn, id);
		seal_engine_windows(&mut operator, &mut host, seal).unwrap();
		forget_sealed_groups(&mut operator, &mut host, seal).unwrap();
	}

	assert_eq!(
		at_flush_groups(&mut txn, id),
		1,
		"a sealed window that netted to empty must still be named for the flush, or its accumulator is never forgotten"
	);
}

fn count_of(column: &str) -> Expression {
	Expression::Call(CallExpression {
		func: IdentExpression(Fragment::internal("math::count")),
		args: vec![Expression::Column(ColumnExpression(ColumnIdentifier {
			object: ColumnObject::Alias(Fragment::internal(column)),
			name: Fragment::internal(column),
		}))],
		fragment: Fragment::internal("math::count"),
		full_fragment: Fragment::internal("math::count"),
	})
}

fn timed_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::optional(ValueType::DateTime)),
	])
}

fn counting_window(operator: u64) -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: Some(timed_layout()),
		operator: OperatorId(operator),
		kind: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_seconds(10).unwrap()),
		},
		group_by: Vec::new(),
		aggregations: vec![count_of("k")],
		runtime_context: RuntimeContext::testing(0, 1),
		routines: in_process_functions_default(Routines::builder()).configure(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the counting window must build")
}

fn apply_one_row(time: Value) -> (DeferredTransaction, OperatorId, Result<OperatorOutput, ValueError>) {
	let engine = TestEngine::new();
	let mut operator = counting_window(1);
	let id = operator.core.operator;
	let rows = rows_of(
		&timed_layout(),
		vec![vec![
			("k", Value::Int32(1)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(1)),
			(SystemColumn::Time.name(), time),
		]],
	);
	let change = Change::from_flow(
		id,
		ChangeVersion::from(CommitVersion(1)),
		vec![Diff::insert(rows)],
		at_millis(5_000),
	);
	let mut txn = txn_at(&engine, 1);
	let result = operator.apply(&mut TxnHostContext::new(&mut txn, id), change);
	(txn, id, result)
}

#[test]
fn a_window_row_without_event_time_is_refused_and_writes_no_state() {
	// Without the refusal the row is silently counted into a 1970 window that never existed.
	let (mut txn, id, result) = apply_one_row(Value::none());

	let error = result.expect_err("a none #time must be refused, never defaulted to the epoch");
	assert!(
		error.to_string().contains("window row has no event time"),
		"the refusal must name the missing event time, got: {error}"
	);
	assert!(scan_operator(&mut txn, id).is_empty(), "a refused row must leave no operator state behind");
}

#[test]
fn a_window_row_with_event_time_is_admitted_and_writes_state() {
	// Twin of the refusal: proves the refusal is about the none, not about the window setup.
	let (mut txn, id, result) = apply_one_row(Value::DateTime(at_millis(5_000)));

	result.expect("a row with a real #time must be admitted");
	assert!(!scan_operator(&mut txn, id).is_empty(), "an admitted row must write window state");
}

fn sum_of(column: &str) -> Expression {
	Expression::Call(CallExpression {
		func: IdentExpression(Fragment::internal("math::sum")),
		args: vec![Expression::Column(ColumnExpression(ColumnIdentifier {
			object: ColumnObject::Alias(Fragment::internal(column)),
			name: Fragment::internal(column),
		}))],
		fragment: Fragment::internal("math::sum"),
		full_fragment: Fragment::internal("math::sum"),
	})
}

fn untyped_summing_window(operator: u64) -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: None,
		operator: OperatorId(operator),
		kind: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_seconds(10).unwrap()),
		},
		group_by: Vec::new(),
		aggregations: vec![sum_of("k")],
		runtime_context: RuntimeContext::testing(0, 1),
		routines: in_process_functions_default(Routines::builder()).configure(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the untyped summing window must build")
}

fn aggregate_fields(operator: &WindowOperator) -> Vec<FieldType> {
	HostOperator::output_layout(operator)
		.unwrap()
		.expect("a window declares its output")
		.user_columns()
		.map(|column| column.field_type.clone())
		.collect()
}

#[test]
fn an_aggregate_whose_type_is_unknown_is_declared_optional_any() {
	// An aggregate can emit none; declaring its unknown-typed output non-optional puts a none into a slot that
	// refuses it.
	assert_eq!(aggregate_fields(&untyped_summing_window(1)), vec![FieldType::optional_any()]);
}

#[test]
fn an_aggregate_of_a_constant_keeps_its_exact_type_without_a_parent_layout() {
	// Binding nothing without a parent layout typed sum(1) as Any, so the sink lost the type it checks against.
	let window = WindowOperator::new(WindowConfig {
		parent_layout: None,
		operator: OperatorId(2),
		kind: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_seconds(10).unwrap()),
		},
		group_by: Vec::new(),
		aggregations: vec![Expression::Call(CallExpression {
			func: IdentExpression(Fragment::internal("math::sum")),
			args: vec![Expression::Constant(ConstantExpression::Number {
				fragment: Fragment::internal("1"),
			})],
			fragment: Fragment::internal("math::sum"),
			full_fragment: Fragment::internal("math::sum"),
		})],
		runtime_context: RuntimeContext::testing(0, 1),
		routines: in_process_functions_default(Routines::builder()).configure(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the constant summing window must build");
	let fields = aggregate_fields(&window);
	assert_eq!(fields.len(), 1);
	assert!(fields[0].optional && fields[0].value_type != ValueType::Any, "{:?}", fields[0]);
}

#[test]
fn an_aggregate_whose_type_is_known_is_declared_optional_of_that_type() {
	// The twin of the untyped case: a typed aggregate keeps its type and is optional as well.
	let fields = aggregate_fields(&counting_window(1));
	assert_eq!(fields.len(), 1);
	assert!(fields[0].optional && fields[0].value_type != ValueType::Any, "{:?}", fields[0]);
}
