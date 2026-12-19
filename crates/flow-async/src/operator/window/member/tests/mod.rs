// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Write, sync::Arc};

use reifydb_codec::row::{layout::RowLayout, pod::EncodedPodRow};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion, WindowKind, WindowSize},
	expression::{
		Expression,
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
		identifier::{ColumnIdentifier, ColumnObject},
	},
	key::{
		any::TaggedKey,
		operator::{
			keyspace::timer::TimerWheelKey,
			state::{GroupStateKey, KeyspaceId, group::GroupId},
		},
	},
	operator_with::MemberWith,
	state::{
		timer::{TimerKind, split_member_timer_key},
		typed::SuffixBytes,
	},
};
use reifydb_flow::context::FlowContext;
use reifydb_routine::function::in_process_functions_default;
use reifydb_routine_abi::registry::Routines;
use reifydb_runtime::context::RuntimeContext;
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, normalized_columns, rows_of};
use reifydb_value::{
	error::ValueError,
	factory::time::at_millis,
	fragment::Fragment,
	value::{
		Value,
		datetime::DateTime,
		duration::Duration,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{
	operator::{
		HostOperator, OperatorOutput, TargetedDiffs,
		host::TxnHostContext,
		state::tests::{scan_operator, whole_keyspace},
		window::{
			member::MemberWindowConfig,
			operator::{WindowConfig, WindowOperator},
		},
	},
	timer::{Timer, wheel::TimerWheel},
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		state::{StateExtension, StateRange, decode_payload},
		tests::FlowTxn,
	},
};

mod build;
mod cell;
mod equal;
mod once;
mod route;
mod single;

const NODE: OperatorId = OperatorId(100);

const STATES: [OperatorId; 3] = [OperatorId(1), OperatorId(2), OperatorId(3)];

const SIZES: [i64; 3] = [1_000, 60_000, 3_600_000];

fn column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal(name)),
		name: Fragment::internal(name),
	}))
}

fn call(function: &str, name: &str) -> Expression {
	Expression::Call(CallExpression {
		func: IdentExpression(Fragment::internal(function)),
		args: vec![column(name)],
		fragment: Fragment::internal(function),
		full_fragment: Fragment::internal(function),
	})
}

fn input_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		("v", TypeSpec::bare(ValueType::Int64)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::optional(ValueType::DateTime)),
	])
}

fn tumbling(size_ms: i64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(Duration::from_milliseconds(size_ms).expect("a test size is representable")),
	}
}

fn routines() -> Routines {
	in_process_functions_default(Routines::builder()).configure()
}

fn single_window(operator: u64, size_ms: i64) -> WindowOperator {
	single_window_of(operator, size_ms, column("k"), routines())
}

fn single_window_of(operator: u64, size_ms: i64, group_by: Expression, routines: Routines) -> WindowOperator {
	WindowOperator::new(WindowConfig {
		parent_layout: Some(input_layout()),
		operator: OperatorId(operator),
		kind: tumbling(size_ms),
		group_by: vec![group_by],
		aggregations: vec![call("math::sum", "v"), call("math::count", "v")],
		runtime_context: RuntimeContext::testing(0, 1),
		routines,
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the single window must build")
}

fn row(number: u64, key: i32, at_ms: i64, value: i64) -> Vec<(&'static str, Value)> {
	vec![
		("k", Value::Int32(key)),
		("v", Value::Int64(value)),
		(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
		(SystemColumn::Time.name(), Value::DateTime(at_millis(at_ms))),
	]
}

fn insert(number: u64, key: i32, at_ms: i64, value: i64) -> Diff {
	Diff::insert(rows_of(&input_layout(), vec![row(number, key, at_ms, value)]))
}

fn update(number: u64, key: i32, at_ms: i64, from: i64, to: i64) -> Diff {
	let layout = input_layout();
	Diff::update(
		rows_of(&layout, vec![row(number, key, at_ms, from)]),
		rows_of(&layout, vec![row(number, key, at_ms, to)]),
	)
}

fn remove(number: u64, key: i32, at_ms: i64, value: i64) -> Diff {
	Diff::remove(rows_of(&input_layout(), vec![row(number, key, at_ms, value)]))
}

enum Step {
	Batch(Vec<Diff>),
	Watermark(i64),
}

struct Emitted {
	targets: Vec<Vec<Diff>>,
	fired: Vec<Timer>,
}

impl Emitted {
	fn target(&self, index: usize) -> Vec<Diff> {
		self.targets.get(index).cloned().unwrap_or_default()
	}
}

fn steps() -> Vec<Step> {
	vec![
		Step::Batch(vec![insert(1, 1, 500, 10), insert(2, 2, 1_500, 5)]),
		Step::Batch(vec![update(1, 1, 500, 10, 12)]),
		Step::Batch(vec![remove(2, 2, 1_500, 5)]),
		Step::Batch(vec![insert(3, 2, 1_600, 7)]),
		Step::Watermark(70_000),
		Step::Batch(vec![insert(4, 1, 700, 99)]),
		Step::Batch(vec![insert(5, 1, 70_500, 1)]),
	]
}

fn member_window(members: Vec<MemberWith>) -> Result<WindowOperator, ValueError> {
	member_window_of(members, column("k"), routines())
}

fn member_window_of(
	members: Vec<MemberWith>,
	group_by: Expression,
	routines: Routines,
) -> Result<WindowOperator, ValueError> {
	WindowOperator::merged(MemberWindowConfig {
		parent_layout: Some(input_layout()),
		operator: NODE,
		members,
		group_by: vec![group_by],
		aggregations: vec![call("math::sum", "v"), call("math::count", "v")],
		runtime_context: RuntimeContext::testing(0, 1),
		routines,
		drop: None,
		ctx: Arc::new(FlowContext::default()),
	})
}

fn members_of(kinds: Vec<WindowKind>) -> Vec<MemberWith> {
	kinds.into_iter()
		.zip(STATES)
		.map(|(window, state)| MemberWith {
			state,
			window,
			immutable: None,
		})
		.collect()
}

fn group_window() -> WindowOperator {
	member_window(members_of(SIZES.into_iter().map(tumbling).collect())).expect("the member window must build")
}

fn host_of<'a>(txn: &'a mut DeferredTransaction, operator: &WindowOperator) -> TxnHostContext<'a, DeferredTransaction> {
	TxnHostContext::new(txn, operator.id()).with_member_states(operator.member_states())
}

fn txn_at(engine: &TestEngine, step: u64) -> DeferredTransaction {
	let mut txn = engine.flow_txn().at(CommitVersion(step)).deferred();
	txn.set_batch_time(Some(at_millis(i64::try_from(step).expect("a test step fits in i64 milliseconds"))));
	txn
}

fn change(node: OperatorId, step: usize, diffs: Vec<Diff>) -> Change {
	let version = u64::try_from(step).expect("a test step fits in u64") + 1;
	Change::from_flow(
		node,
		ChangeVersion::from(CommitVersion(version)),
		diffs,
		at_millis(i64::try_from(version).expect("a test step fits in i64") * 10),
	)
}

fn hex(bytes: &[u8]) -> String {
	bytes.iter().fold(String::new(), |mut out, byte| {
		write!(out, "{byte:02x}").expect("writing to a string cannot fail");
		out
	})
}

fn keyspace_of(key: &TaggedKey) -> Option<KeyspaceId> {
	let TaggedKey::OperatorState(decoded) = key else {
		panic!("an operator scan must return operator state keys");
	};
	GroupStateKey::from_framed(decoded.inner()).and_then(|inner| inner.keyspace())
}

fn is_timer_row(key: &TaggedKey) -> bool {
	matches!(keyspace_of(key), Some(keyspace) if keyspace == KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL || keyspace == KeyspaceId::TIMER_INDEX)
}

fn state_rows(txn: &mut DeferredTransaction, operator: OperatorId) -> Vec<String> {
	let mut rows: Vec<String> = scan_operator(txn, operator)
		.iter()
		.map(|row| format!("{}={}", hex(row.key.encode().as_slice()), hex(row.bytes.as_slice())))
		.collect();
	rows.sort();
	rows
}

fn window_rows(txn: &mut DeferredTransaction, operator: OperatorId) -> Vec<String> {
	let mut rows: Vec<String> = scan_operator(txn, operator)
		.iter()
		.filter(|row| !is_timer_row(&row.key))
		.map(|row| format!("{}={}", hex(row.key.encode().as_slice()), hex(row.bytes.as_slice())))
		.collect();
	rows.sort();
	rows
}

fn armed(txn: &mut DeferredTransaction, node: OperatorId) -> Vec<(DateTime, TimerKind, Vec<u8>)> {
	txn.state_range(
		node,
		StateRange::forward(whole_keyspace(GroupId::ROOT, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL), "test"),
	)
	.expect("the wheel must scan")
	.items
	.iter()
	.map(|item| {
		let TaggedKey::OperatorState(decoded) = &item.key else {
			panic!("a wheel row must decode");
		};
		let suffix = TimerWheelKey::from_suffix_bytes(&decoded.suffix).expect("a wheel row must decode");
		let key = decode_payload::<Vec<u8>>(&EncodedPodRow::from(item.bytes.clone()))
			.expect("a wheel row holds its timer key");
		(suffix.due.0, suffix.kind.0, key)
	})
	.collect()
}

fn armed_of_member(txn: &mut DeferredTransaction, member: u8) -> Vec<(DateTime, TimerKind, Vec<u8>)> {
	armed(txn, NODE)
		.into_iter()
		.filter_map(|(due, kind, key)| {
			let (index, rest) = split_member_timer_key(&key)?;
			(index == member).then(|| (due, kind, rest.to_vec()))
		})
		.collect()
}

fn targets(output: OperatorOutput) -> Vec<Vec<Diff>> {
	match output.diffs {
		TargetedDiffs::All(diffs) => vec![diffs.iter().cloned().collect()],
		TargetedDiffs::PerMember(members) => {
			members.iter().map(|diffs| diffs.iter().cloned().collect()).collect()
		}
	}
}

fn apply(txn: &mut DeferredTransaction, operator: &mut WindowOperator, step: usize, diffs: Vec<Diff>) -> Emitted {
	let batch = change(operator.id(), step, diffs);
	let output = operator.apply(&mut host_of(txn, operator), batch).expect("the batch applies");
	Emitted {
		targets: targets(output),
		fired: Vec::new(),
	}
}

fn advance(txn: &mut DeferredTransaction, operator: &mut WindowOperator, watermark_ms: i64) -> Emitted {
	let watermark = at_millis(watermark_ms);
	let mut emitted = Emitted {
		targets: Vec::new(),
		fired: Vec::new(),
	};
	loop {
		txn.set_flow_watermark(watermark);
		let due = TimerWheel::take_due(operator.id(), txn, watermark, usize::MAX, None)
			.expect("the wheel must scan")
			.timers;
		if due.is_empty() {
			return emitted;
		}
		for timer in due {
			txn.set_batch_time(Some(timer.due));
			emitted.fired.push(timer.clone());
			let output = operator.on_timer(&mut host_of(txn, operator), timer).expect("the timer fires");
			for (index, diffs) in output.map(targets).unwrap_or_default().into_iter().enumerate() {
				if emitted.targets.len() <= index {
					emitted.targets.resize_with(index + 1, Vec::new);
				}
				emitted.targets[index].extend(diffs);
			}
		}
	}
}

fn drive(txn: &mut DeferredTransaction, operator: &mut WindowOperator) -> Vec<Emitted> {
	steps().into_iter()
		.enumerate()
		.map(|(index, step)| match step {
			Step::Batch(diffs) => apply(txn, operator, index, diffs),
			Step::Watermark(at) => advance(txn, operator, at),
		})
		.collect()
}

fn user_values(operator: &WindowOperator, diffs: &[Diff]) -> Vec<Vec<Value>> {
	let layout = operator.output_layout().expect("the layout resolves").expect("a window declares its output");
	diffs.iter()
		.flat_map(|diff| {
			let rows = diff.post().or_else(|| diff.pre()).expect("a diff carries rows");
			let columns = normalized_columns(&layout, rows);
			(0..rows.len())
				.map(|row| {
					columns.iter().map(|(_, values)| values[row].clone()).collect::<Vec<Value>>()
				})
				.collect::<Vec<_>>()
		})
		.collect()
}
