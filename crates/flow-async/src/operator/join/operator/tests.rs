// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::rows_layout;

use super::*;

const TIERS: u64 = 2;
const EXTRA: u64 = 5;

fn h(v: u128) -> Hash128 {
	Hash128(v)
}

#[test]
fn groups_duplicate_keys_and_preserves_first_occurrence_order() {
	let keys = vec![Some(h(0xA)), Some(h(0xB)), Some(h(0xA)), Some(h(0xC)), Some(h(0xB))];
	let (order, groups, undefined) = group_by_key(&keys);

	assert_eq!(order, vec![h(0xA), h(0xB), h(0xC)], "keys must appear in first-occurrence order");
	assert_eq!(groups[&h(0xA)], vec![0, 2], "indices within a group keep input order");
	assert_eq!(groups[&h(0xB)], vec![1, 4]);
	assert_eq!(groups[&h(0xC)], vec![3]);
	assert!(undefined.is_empty());

	let regrouped: usize = order.iter().map(|k| groups[k].len()).sum();
	assert_eq!(regrouped, 5, "every defined row is grouped exactly once");
}

#[test]
fn routes_none_keys_to_undefined_without_grouping_them() {
	let keys = vec![None, Some(h(0xA)), None, Some(h(0xA))];
	let (order, groups, undefined) = group_by_key(&keys);

	assert_eq!(order, vec![h(0xA)]);
	assert_eq!(groups[&h(0xA)], vec![1, 3]);
	assert_eq!(undefined, vec![0, 2], "none-key rows are collected in input order, separately");
}

#[test]
fn empty_input_yields_empty_partitions() {
	let (order, groups, undefined) = group_by_key(&[]);
	assert!(order.is_empty());
	assert!(groups.is_empty());
	assert!(undefined.is_empty());
}

use std::{ops::Bound, slice::from_ref, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{bytes::EncodedBytes, layout::RowLayout, operator::state::decode, shape::RowShape, view::Row};
use reifydb_core::interface::store::{MultiVersionRow, WalkStep};
use reifydb_flow::{
	time_domain::JoinTime,
	txn::{Find, FlowBatch, FlowGet, Intern, Resolve},
};
use reifydb_flow_window::{
	state::forget_pass::{StoreForgetter, drain, enqueue},
	timer::Timer,
};
use reifydb_model::{
	actors::pending::Pending,
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::dictionary::Dictionary,
		change::{Change, Diff},
	},
	key::{
		any::TaggedKey,
		bound::TaggedKeyBoundRange,
		operator::{
			keyspace::join::{JoinLeft, JoinRight, JoinRowForgetState as JoinRowForget},
			state::{GroupStateKey, KeyspaceId},
			traits::Keyspace,
		},
	},
	metrics::{heap::DropCounts, scan::PageRequests},
	state::timer::TimerKind,
};
use reifydb_rql_expression_compile::expression::parse_expression;
use reifydb_runtime::context::{clock::Clock, transaction::TransactionContext};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, row_values, rows_of},
};
use reifydb_transaction_api::multi::{RangeScope, transaction::read::MultiReadTransaction};
use reifydb_value::{
	factory::time::at_millis,
	value::{
		Value,
		dictionary::DictionaryEntryId,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::{
	operator::{
		HostOperator, OperatorOutput,
		host::TxnHostContext,
		join::{Identity, rows::SideRows, state::JoinState, strategy::hash::decode::merge_runs},
		sink::DurableSink,
		state::tests::{scan_operator, whole_keyspace},
	},
	timer::{extension::TimerExtension, wheel::TimerWheel},
	transaction::{
		FlowTransaction,
		deferred::DeferredTransaction,
		join_forget::join_forget_key,
		operator_queue::{OperatorQueueExtension, TxnOperatorQueues},
		pending_get,
		row_number::RowNumberExtension,
		source_watermark::Reach,
		state::{StateExtension, StateRange},
		substrate::{FlowSubstrate, tests::persist},
		tests::FlowTxn,
	},
};

fn join(operator: u64, left_forget: Option<Duration>, right_forget: Option<Duration>) -> JoinOperator {
	join_with(operator, Emit::On, None, left_forget, right_forget)
}

fn join_with(
	operator: u64,
	emit: Emit,
	pick: Option<JoinPick>,
	left_forget: Option<Duration>,
	right_forget: Option<Duration>,
) -> JoinOperator {
	JoinOperator::new(
		JoinSideConfig {
			operator: OperatorId(operator + 1_000),
			exprs: parse_expression("k").expect("the left key parses"),
			layout: key_layout().user_layout().unwrap(),
		},
		JoinSideConfig {
			operator: OperatorId(operator + 2_000),
			exprs: parse_expression("k").expect("the right key parses"),
			layout: key_layout().user_layout().unwrap(),
		},
		OperatorId(operator),
		JoinType::Left,
		None,
		Routines::empty(),
		RuntimeContext::testing(0, 1),
		emit,
		false,
		pick,
		left_forget,
		right_forget,
		JoinTime::Newer,
		Arc::new(FlowContext::default()),
	)
	.expect("the join operator must build")
	.with_input_layouts(Some(key_layout()), Some(key_layout()))
}

fn seconds(value: i64) -> Duration {
	Duration::from_seconds(value).unwrap()
}

fn txn_at(engine: &TestEngine, step: u64) -> DeferredTransaction {
	let mut txn = engine.flow_txn().at(CommitVersion(step)).deferred();
	txn.set_batch_time(Some(DateTime::from_nanos(i64::try_from(step).expect("test step fits in i64 nanoseconds"))));
	txn
}

fn key_layout() -> RowLayout {
	layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn side_rows_of(layout: &RowLayout, rows: Vec<Row>) -> SideRows {
	SideRows::new(layout, rows.into()).unwrap()
}

fn output(op: &JoinOperator) -> RowLayout {
	op.output_layout().unwrap().expect("a join declares its output layout")
}

fn rows(keys: &[i32], numbers: &[u64], at: DateTime) -> SideRows {
	let layout = key_layout();
	let rows = keys
		.iter()
		.zip(numbers)
		.map(|(k, number)| {
			vec![
				("k", Value::Int32(*k)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*number)),
				(SystemColumn::Time.name(), Value::DateTime(at)),
			]
		})
		.collect();
	side_rows_of(&layout, rows_of(&layout, rows))
}

fn insert(op: &mut JoinOperator, txn: &mut DeferredTransaction, side: JoinSide, post: &SideRows) -> Vec<Diff> {
	let mut state = JoinState::new(Vec::new(), Vec::new());
	let mut result = Vec::new();
	let operator = op.operator;
	op.apply_join_insert(&mut TxnHostContext::new(txn, operator), post, side, &mut state, &mut result).unwrap();
	result
}

fn remove(op: &mut JoinOperator, txn: &mut DeferredTransaction, side: JoinSide, pre: &SideRows) -> Vec<Diff> {
	let mut state = JoinState::new(Vec::new(), Vec::new());
	let mut result = Vec::new();
	let operator = op.operator;
	op.apply_join_remove(&mut TxnHostContext::new(txn, operator), pre, side, &mut state, &mut result).unwrap();
	result
}

fn update(
	op: &mut JoinOperator,
	txn: &mut DeferredTransaction,
	side: JoinSide,
	pre: &SideRows,
	post: &SideRows,
) -> Vec<Diff> {
	let mut state = JoinState::new(Vec::new(), Vec::new());
	let mut result = Vec::new();
	let operator = op.operator;
	op.apply_join_update(&mut TxnHostContext::new(txn, operator), pre, post, side, &mut state, &mut result)
		.unwrap();
	result
}

fn hash_of(op: &JoinOperator, side: JoinSide, columns: &SideRows, row_idx: usize) -> Hash128 {
	op.compute_join_keys(columns, side).unwrap()[row_idx].expect("the join key is defined")
}

fn group_of(hash: &Hash128) -> GroupId {
	GroupId::hashed(*hash)
}

fn join_forget_of(
	op: &JoinOperator,
	txn: &mut DeferredTransaction,
	group: GroupId,
	side: JoinSide,
	row_number: u64,
) -> Option<DateTime> {
	let key = join_forget_key(group, side.tag(), RowNumber(row_number));
	txn.state_get(op.operator, from_ref(&key))
		.unwrap()
		.pop()
		.flatten()
		.map(|row| decode::<JoinRowForget>(&row).unwrap().at)
}

fn due_index_rows(op: &JoinOperator, txn: &mut DeferredTransaction) -> usize {
	txn.operator_queue_peek(op.operator, KeyspaceId::OPERATOR_QUEUE_JOIN_FORGET_DUE, Bound::Unbounded, usize::MAX)
		.len()
}

fn armed_timers(op: &JoinOperator, txn: &mut DeferredTransaction) -> usize {
	txn.operator_queue_peek(op.operator, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, Bound::Unbounded, usize::MAX).len()
}

fn slot_row(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> Option<(RowNumber, Vec<u8>)> {
	let state = JoinState::new(Vec::new(), Vec::new());
	state.right
		.rows_for_group(&mut TxnHostContext::new(txn, op.operator), group, None, 2)
		.unwrap()
		.into_iter()
		.next()
		.map(|(number, content)| (number, content.as_slice().to_vec()))
}

fn slot_holder(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> Option<u64> {
	slot_row(op, txn, group).map(|(number, _)| number.value())
}

fn slot_content(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> Vec<u8> {
	slot_row(op, txn, group).expect("the slot must hold a row").1
}

fn group_rows(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId) -> usize {
	scan_operator(txn, op.operator)
		.iter()
		.filter(|item| matches!(&item.key, TaggedKey::OperatorState(key) if key.group == group))
		.count()
}

fn side_rows(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId, side: JoinSide) -> usize {
	let keyspace = match side {
		JoinSide::Left => JoinLeft::ID,
		JoinSide::Right => JoinRight::ID,
	};
	txn.state_range(op.operator, StateRange::forward(whole_keyspace(group, keyspace), "test")).unwrap().items.len()
}

fn ledger_rows(op: &JoinOperator, txn: &mut DeferredTransaction, group: GroupId, keyspace: KeyspaceId) -> usize {
	txn.state_range(op.operator, StateRange::forward(whole_keyspace(group, keyspace), "test")).unwrap().items.len()
}

fn unmatched_mapping(op: &JoinOperator, txn: &mut DeferredTransaction, left: u64) -> Option<RowNumber> {
	txn.get_join_row_numbers(op.operator, &[JoinOperator::unmatched_left_key(RowNumber(left))]).unwrap().remove(0)
}

fn fire(op: &mut JoinOperator, txn: &mut DeferredTransaction, due: DateTime) -> Option<OperatorOutput> {
	let operator = op.operator;
	let timer = Timer {
		due,
		kind: TimerKind::ForgetPass,
		key: JoinOperator::timer_key(),
	};
	txn.disarm_timer(operator, &timer).unwrap();
	op.on_timer(&mut TxnHostContext::new(txn, operator), timer).unwrap()
}

fn commit(engine: &TestEngine, txn: &mut DeferredTransaction) {
	let taken = txn.take_pending();
	persist(&engine.inner().operator_state(), &taken);
}

struct CountingTxn {
	inner: DeferredTransaction,
	scan_starts: Vec<EncodedKey>,
}

impl CountingTxn {
	fn scans_from(&self, start: &EncodedKey) -> usize {
		self.scan_starts.iter().filter(|recorded| recorded.as_slice() == start.as_slice()).count()
	}
}

impl FlowGet for CountingTxn {
	fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		pending_get(self, keys)
	}
}

impl FlowBatch for CountingTxn {
	fn set(&mut self, keys: Vec<EncodedKey>, rows: Vec<EncodedBytes>) -> Result<(), ValueError> {
		self.pending_mut().insert(keys, rows);
		Ok(())
	}

	fn remove(&mut self, keys: Vec<EncodedKey>) -> Result<(), ValueError> {
		self.pending_mut().remove(keys);
		Ok(())
	}
}

impl Resolve for CountingTxn {
	fn dictionary(&mut self, _id: DictionaryId) -> Result<Option<Dictionary>, ValueError> {
		panic!("a join over plain columns never resolves a dictionary")
	}

	fn resolve(
		&mut self,
		_dictionary: &Dictionary,
		_ids: &[DictionaryEntryId],
	) -> Result<Vec<Option<Value>>, ValueError> {
		panic!("a join over plain columns never resolves a dictionary")
	}
}

impl Find for CountingTxn {
	fn find(
		&mut self,
		_dictionary: &Dictionary,
		_values: &[Value],
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		panic!("a join over plain columns never finds a dictionary value")
	}
}

impl Intern for CountingTxn {
	fn intern(
		&mut self,
		_dictionary: &Dictionary,
		_values: &[Value],
	) -> Result<Vec<DictionaryEntryId>, ValueError> {
		panic!("a join over plain columns never interns a dictionary value")
	}
}

impl FlowTransaction for CountingTxn {
	fn version(&self) -> CommitVersion {
		self.inner.version()
	}

	fn context(&self) -> &Arc<TransactionContext> {
		self.inner.context()
	}

	fn clock(&self) -> &Clock {
		self.inner.clock()
	}

	fn catalog(&self) -> &Catalog {
		self.inner.catalog()
	}

	fn query(&self) -> MultiReadTransaction {
		self.inner.query()
	}

	fn substrate(&self) -> &FlowSubstrate {
		self.inner.substrate()
	}

	fn pending(&self) -> &Pending {
		self.inner.pending()
	}

	fn pending_mut(&mut self) -> &mut Pending {
		self.inner.pending_mut()
	}

	fn operator_queues_mut(&mut self) -> &mut TxnOperatorQueues {
		self.inner.operator_queues_mut()
	}

	fn batch_time_if_set(&self) -> Option<DateTime> {
		self.inner.batch_time_if_set()
	}

	fn set_batch_time(&mut self, at: Option<DateTime>) {
		self.inner.set_batch_time(at)
	}

	fn flow_watermark(&self) -> Option<DateTime> {
		self.inner.flow_watermark()
	}

	fn set_flow_watermark(&mut self, flow_watermark: DateTime) {
		self.inner.set_flow_watermark(flow_watermark)
	}

	fn source_watermark_cache(&mut self) -> &mut HashMap<OperatorId, Reach> {
		self.inner.source_watermark_cache()
	}

	fn row_shape_cache(&mut self, operator: OperatorId) -> &mut HashMap<EncodedKey, RowShape> {
		self.inner.row_shape_cache(operator)
	}

	fn run_durable_sink(&mut self, sink: &mut dyn DurableSink, change: Change) -> Result<Change, ValueError> {
		self.inner.run_durable_sink(sink, change)
	}

	fn run_durable_sink_timer(
		&mut self,
		sink: &mut dyn DurableSink,
		timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		self.inner.run_durable_sink_timer(sink, timer)
	}

	fn storage_get_many(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.inner.storage_get_many(keys)
	}

	fn storage_range(
		&mut self,
		range: TaggedKeyBoundRange,
		scope: RangeScope,
		step: WalkStep,
	) -> Box<dyn Iterator<Item = Result<MultiVersionRow<TaggedKey>, ValueError>> + Send + '_> {
		match range.encode().start {
			Bound::Included(start) | Bound::Excluded(start) => self.scan_starts.push(start),
			Bound::Unbounded => {}
		}
		self.inner.storage_range(range, scope, step)
	}

	fn fetch_state(
		&mut self,
		id: OperatorId,
		keys: &[GroupStateKey],
	) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.inner.fetch_state(id, keys)
	}
}

fn left_scan_start(operator: OperatorId, group: GroupId) -> EncodedKey {
	let range = whole_keyspace(group, JoinLeft::ID).for_operator(operator).encode();
	match range.start {
		Bound::Included(key) | Bound::Excluded(key) => key,
		Bound::Unbounded => panic!("a keyspace range must be bounded below"),
	}
}

fn left_scans_freeing_due_rights(operator: u64, rights: usize) -> usize {
	let engine = TestEngine::new();
	let mut op = join(operator, Some(seconds(3_600)), Some(seconds(10)));
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7; 6], &[1, 2, 3, 4, 5, 6], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let numbers: Vec<u64> = (0..rights as u64).map(|offset| 100 + offset).collect();
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&vec![7; rights], &numbers, at_millis(9_000)));
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	let start = left_scan_start(op.operator, group);

	let mut counting = CountingTxn {
		inner: txn,
		scan_starts: Vec::new(),
	};
	let timer = Timer {
		due: at_millis(19_001),
		kind: TimerKind::ForgetPass,
		key: JoinOperator::timer_key(),
	};
	counting.disarm_timer(op.operator, &timer).unwrap();
	let operator = op.operator;
	op.on_timer(&mut TxnHostContext::new(&mut counting, operator), timer).unwrap();

	counting.scans_from(&start)
}

#[test]
fn an_inserted_row_is_armed_one_forget_past_its_own_event_time() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));

	insert(&mut op, &mut txn, JoinSide::Left, &left);

	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(15_001)),
		"the due time is event time + forget + the strict gate step"
	);
	assert_eq!(armed_timers(&op, &mut txn), 1, "and exactly one forget pass timer covers the operator");
}

#[test]
fn a_row_armed_below_a_settled_scan_start_is_still_forgotten() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let early = rows(&[7], &[1], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &early);
	let group = group_of(&hash_of(&op, JoinSide::Left, &early, 0));

	fire(&mut op, &mut txn, at_millis(9_000));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 1),
		Some(at_millis(15_001)),
		"the pass must settle its scan start on this forget entry, which outlives the fire"
	);

	insert(&mut op, &mut txn, JoinSide::Left, &rows(&[7], &[2], at_millis(1_000)));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 2),
		Some(at_millis(11_001)),
		"the backfilled row must arm below the settled scan start or this test proves nothing"
	);

	fire(&mut op, &mut txn, at_millis(12_000));

	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 2),
		None,
		"a due scan that starts above the backfilled row leaves it unforgotten forever"
	);
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 1),
		Some(at_millis(15_001)),
		"and the row past the fire must keep its arming"
	);
}

#[test]
fn an_update_moves_the_rows_timer_rather_than_adding_a_second() {
	let engine = TestEngine::new();
	let mut op = join(2, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let pre = rows(&[7], &[42], at_millis(5_000));
	let post = rows(&[7], &[42], at_millis(20_000));
	insert(&mut op, &mut txn, JoinSide::Left, &pre);

	update(&mut op, &mut txn, JoinSide::Left, &pre, &post);

	let group = group_of(&hash_of(&op, JoinSide::Left, &post, 0));
	assert_eq!(armed_timers(&op, &mut txn), 1, "an update re-arms one timer, it does not add one");
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(30_001)),
		"and the due time follows the row's own last write"
	);
}

#[test]
fn a_row_still_inside_its_forget_survives_a_forget_pass_fire() {
	let engine = TestEngine::new();
	let mut op = join(3, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));

	fire(&mut op, &mut txn, at_millis(15_000));

	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "the row must keep its state");
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(15_001)),
		"and its join forget entry must survive untouched"
	);
	assert_eq!(armed_timers(&op, &mut txn), 1, "its timer is not due and must be armed again");
}

#[test]
fn removing_a_row_takes_its_join_forget_and_its_timer_with_it() {
	let engine = TestEngine::new();
	let mut op = join(4, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));

	remove(&mut op, &mut txn, JoinSide::Left, &left);

	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		None,
		"the join forget entry must go with the row"
	);
	assert_eq!(armed_timers(&op, &mut txn), 0, "and the timer that addressed it must be disarmed");
}

#[test]
fn a_sibling_row_under_the_same_key_outlives_its_forgotten_neighbour() {
	let engine = TestEngine::new();
	let mut op = join(5, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let early = rows(&[7], &[1], at_millis(5_000));
	let late = rows(&[7], &[2], at_millis(50_000));
	insert(&mut op, &mut txn, JoinSide::Left, &early);
	insert(&mut op, &mut txn, JoinSide::Left, &late);
	let group = group_of(&hash_of(&op, JoinSide::Left, &early, 0));

	fire(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 1),
		None,
		"the due row's join forget entry must go"
	);
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 2),
		Some(at_millis(60_001)),
		"its neighbour under the same key must keep its own join forget entry"
	);
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "exactly one row was freed");
	assert_eq!(armed_timers(&op, &mut txn), 1, "and the operator re-arms on the next earliest join forget entry");
}

#[test]
fn right_side_traffic_never_extends_a_left_rows_join_forget() {
	let engine = TestEngine::new();
	let mut op = join(6, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));

	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));

	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(15_001)),
		"the left join forget entry must still name the left row's own last write"
	);
	assert_eq!(armed_timers(&op, &mut txn), 1, "and a side with no forget must arm nothing of its own");
}

#[test]
fn a_join_without_a_forget_arms_nothing_at_all() {
	let engine = TestEngine::new();
	let mut op = join(7, None, None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));

	insert(&mut op, &mut txn, JoinSide::Left, &left);

	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		None,
		"no forget means no join forget entry"
	);
	assert_eq!(armed_timers(&op, &mut txn), 0, "and no timer");
}

#[test]
fn a_forgotten_row_frees_its_state_its_join_forget_and_its_output_mapping_without_emitting() {
	let engine = TestEngine::new();
	let mut op = join(8, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	assert!(unmatched_mapping(&op, &mut txn, 42).is_some(), "precondition: the row published downstream");

	let emitted = fire(&mut op, &mut txn, at_millis(15_001));

	assert!(emitted.is_none(), "freeing a forgotten row must publish no diff at all");
	assert_eq!(join_forget_of(&op, &mut txn, group, JoinSide::Left, 42), None, "the join forget entry must go");
	assert_eq!(
		unmatched_mapping(&op, &mut txn, 42),
		None,
		"and so must the output row number, or one leaks per emitted row forever"
	);
}

#[test]
fn a_key_whose_last_row_was_forgotten_loses_the_group_that_carried_it() {
	let engine = TestEngine::new();
	let mut op = join(9, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let hash = hash_of(&op, JoinSide::Left, &left, 0);
	let group = group_of(&hash);

	fire(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(group_rows(&op, &mut txn, group), 0, "the group's range must be left empty");
	assert_eq!(armed_timers(&op, &mut txn), 0, "and the timer that drove the forget must not re-arm");
}

#[test]
fn a_group_is_only_forgotten_once_both_sides_hold_nothing() {
	let engine = TestEngine::new();
	let mut op = join(10, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
	let hash = hash_of(&op, JoinSide::Left, &left, 0);
	let group = group_of(&hash);

	fire(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 0, "the left row is past its own forget");
	assert_eq!(
		side_rows(&op, &mut txn, group, JoinSide::Right),
		1,
		"an unforgotten side keeps its rows and no join forget entry holds the group open on its behalf"
	);
}

#[test]
fn a_row_short_of_its_own_forget_holds_the_groups_timer_open() {
	let engine = TestEngine::new();
	let mut op = join(11, Some(seconds(10)), Some(seconds(3_600)));
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
	let hash = hash_of(&op, JoinSide::Left, &left, 0);
	let group = group_of(&hash);

	fire(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 0, "the left row is past its own forget");
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Right, 99),
		Some(at_millis(3_609_001)),
		"the right row keeps the join forget entry its own longer forget gave it"
	);
	assert_eq!(
		armed_timers(&op, &mut txn),
		1,
		"and the operator re-arms on that join forget entry rather than dropping it"
	);
}

#[test]
fn a_latest_join_forgets_both_sides_on_their_own_forget() {
	let engine = TestEngine::new();
	let mut op = join_with(12, Emit::On, Some(JoinPick::latest()), Some(seconds(10)), Some(seconds(10)));
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));

	insert(&mut op, &mut txn, JoinSide::Left, &left);

	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(15_001)),
		"the left side is an ordinary row set and must be forgotten normally"
	);
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Right, 99),
		Some(at_millis(19_001)),
		"the right row is an ordinary kept row and must be forgotten on its own forget"
	);
	assert_eq!(armed_timers(&op, &mut txn), 1, "and one timer covers the group's earliest join forget entry");
}

#[test]
fn a_latest_join_keeps_only_the_winning_right_row_per_key() {
	let engine = TestEngine::new();
	let mut op = join_with(15, Emit::On, Some(JoinPick::latest()), None, None);
	let mut txn = txn_at(&engine, 100);

	let older = rows(&[7], &[99], at_millis(9_000));
	insert(&mut op, &mut txn, JoinSide::Right, &older);
	let newer = rows(&[7], &[100], at_millis(12_000));
	insert(&mut op, &mut txn, JoinSide::Right, &newer);

	let group = group_of(&hash_of(&op, JoinSide::Right, &older, 0));
	assert_eq!(
		side_rows(&op, &mut txn, group, JoinSide::Right),
		1,
		"a second right row under one key must replace the slot, never accumulate beside it"
	);
	assert_eq!(
		slot_holder(&op, &mut txn, group),
		Some(100),
		"the row the pick selects must be the one left in the slot, not whichever arrived first"
	);
}

#[test]
fn a_latest_join_slot_takes_a_rewrite_of_the_row_it_already_holds() {
	let engine = TestEngine::new();
	let mut op = join_with(17, Emit::On, Some(JoinPick::latest()), None, None);
	let mut txn = txn_at(&engine, 100);

	let first = rows(&[7], &[99], at_millis(9_000));
	insert(&mut op, &mut txn, JoinSide::Right, &first);
	let group = group_of(&hash_of(&op, JoinSide::Right, &first, 0));
	let before = slot_content(&op, &mut txn, group);

	let rewritten = rows(&[7], &[99], at_millis(3_000));
	insert(&mut op, &mut txn, JoinSide::Right, &rewritten);

	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Right), 1, "a rewrite must not add a second row");
	assert_ne!(
		slot_content(&op, &mut txn, group),
		before,
		"a rewrite of the held row must replace its content even when the pick ranks it lower"
	);
}

#[test]
fn a_latest_join_clears_its_slot_only_for_the_row_it_holds() {
	let engine = TestEngine::new();
	let mut op = join_with(16, Emit::On, Some(JoinPick::latest()), None, None);
	let mut txn = txn_at(&engine, 100);

	let held = rows(&[7], &[99], at_millis(9_000));
	insert(&mut op, &mut txn, JoinSide::Right, &held);
	let group = group_of(&hash_of(&op, JoinSide::Right, &held, 0));

	let stranger = rows(&[7], &[42], at_millis(5_000));
	remove(&mut op, &mut txn, JoinSide::Right, &stranger);
	assert_eq!(
		slot_holder(&op, &mut txn, group),
		Some(99),
		"retracting a row number the slot does not hold must leave the slot untouched"
	);

	remove(&mut op, &mut txn, JoinSide::Right, &held);
	assert_eq!(
		side_rows(&op, &mut txn, group, JoinSide::Right),
		0,
		"retracting the row the slot does hold must clear it"
	);
}

#[test]
fn a_snapshot_join_forgets_both_sides_on_their_own_forget() {
	let engine = TestEngine::new();
	let mut op = join_with(13, Emit::Off, None, Some(seconds(10)), Some(seconds(10)));
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));

	insert(&mut op, &mut txn, JoinSide::Left, &left);

	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(15_001)),
		"the left side is unaffected by the flag and must be forgotten normally"
	);
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Right, 99),
		Some(at_millis(19_001)),
		"and the pinned right row must arm too, or a snapshot join grows without bound"
	);
	assert_eq!(armed_timers(&op, &mut txn), 1, "and one timer covers the group's earliest join forget entry");
}

#[test]
fn a_forgotten_left_row_releases_the_published_ledger_it_held() {
	let engine = TestEngine::new();
	let mut op = join_with(14, Emit::Off, None, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	assert_eq!(ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED), 1, "precondition: it published");
	assert_eq!(ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PIN), 1, "precondition: it pinned");

	fire(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(
		ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED),
		0,
		"the published pair must go with the left row that owned it"
	);
	assert_eq!(
		ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PIN),
		0,
		"and its last reference must take the pin with it"
	);
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Right), 1, "while the right row it read survives");
}

#[test]
fn an_update_to_a_forgotten_snapshot_latest_left_row_never_lands_on_its_immutable_id() {
	let engine = TestEngine::new();
	let mut op = join_with(18, Emit::Off, Some(JoinPick::latest()), Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
	let published = insert(&mut op, &mut txn, JoinSide::Left, &rows(&[7], &[42], at_millis(5_000)));
	let immutable: Vec<Value> = published
		.iter()
		.filter_map(|diff| diff.post())
		.flat_map(|post| row_values(&output(&op), post, SystemColumn::RowNumbers.name()))
		.collect();
	assert_eq!(immutable.len(), 1, "precondition: the left row published once, got {published:?}");

	fire(&mut op, &mut txn, at_millis(15_001));
	let out = update(
		&mut op,
		&mut txn,
		JoinSide::Left,
		&rows(&[7], &[42], at_millis(5_000)),
		&rows(&[7], &[42], at_millis(20_000)),
	);

	let landed: Vec<Value> = out
		.iter()
		.filter_map(|diff| diff.post())
		.flat_map(|post| row_values(&output(&op), post, SystemColumn::RowNumbers.name()))
		.collect();
	assert_eq!(landed.len(), 1, "the post of the forgotten row is published once, got {out:?}");
	assert_ne!(landed, immutable, "the post must take a fresh id beside the immutable row, never its id");
}

#[test]
fn a_snapshot_latest_left_row_published_twice_fails_its_remove() {
	// Without the failure, the remove withdraws one of the two rows and the other stays in the view forever.
	let engine = TestEngine::new();
	let mut op = join_with(27, Emit::Off, Some(JoinPick::latest()), None, None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(9_500)));
	insert(&mut op, &mut txn, JoinSide::Left, &left);

	let operator = op.operator;
	let mut state = JoinState::new(Vec::new(), Vec::new());
	let mut host = TxnHostContext::new(&mut txn, operator);
	let error = op
		.apply_join_remove(&mut host, &left, JoinSide::Left, &mut state, &mut Vec::new())
		.expect_err("a second published row must fail the remove");

	assert!(error.to_string().contains("left row 42 holds 2 published rows"), "{error}");
}

#[test]
fn a_siblings_pin_on_the_same_right_row_survives_its_forgotten_neighbour() {
	let engine = TestEngine::new();
	let mut op = join_with(15, Emit::Off, None, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let early = rows(&[7], &[1], at_millis(5_000));
	let late = rows(&[7], &[2], at_millis(50_000));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(9_000)));
	insert(&mut op, &mut txn, JoinSide::Left, &early);
	insert(&mut op, &mut txn, JoinSide::Left, &late);
	let group = group_of(&hash_of(&op, JoinSide::Left, &early, 0));
	assert_eq!(ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED), 2, "precondition: both published");

	fire(&mut op, &mut txn, at_millis(15_001));

	assert_eq!(
		ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PUBLISHED),
		1,
		"exactly the forgotten row's pair goes, never its neighbour's"
	);
	assert_eq!(
		ledger_rows(&op, &mut txn, group, KeyspaceId::JOIN_PIN),
		1,
		"and the pin the sibling still references must stay"
	);
}

#[test]
fn a_committed_join_forget_leaves_neither_of_its_two_rows_behind_once_its_group_is_forgotten() {
	let engine = TestEngine::new();
	let mut op = join(16, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	commit(&engine, &mut txn);
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(15_001)),
		"precondition: the group scoped join forget entry is durable, not merely in the batch"
	);
	assert_eq!(due_index_rows(&op, &mut txn), 1, "precondition: so is the root due row indexing it");

	fire(&mut op, &mut txn, at_millis(15_001));
	commit(&engine, &mut txn);

	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		None,
		"a group driven through free, enqueue and drain must leave no join forget row"
	);
	assert_eq!(due_index_rows(&op, &mut txn), 0, "and no root due row pointing back into it");
}

#[test]
fn a_forget_pass_that_drains_a_join_group_before_its_due_fires_takes_the_root_due_row_with_it() {
	// The root due row sits in the operator queue outside the group; a drain that misses it leaves it dangling.
	let engine = TestEngine::new();
	let mut op = join(17, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let left = rows(&[7], &[42], at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &left);
	let group = group_of(&hash_of(&op, JoinSide::Left, &left, 0));
	commit(&engine, &mut txn);
	assert_eq!(due_index_rows(&op, &mut txn), 1, "precondition: the root due row is durable");

	let mut host = TxnHostContext::new(&mut txn, op.operator);
	enqueue(&mut host, &[group]).unwrap();
	let drained = drain(&mut host, &mut StoreForgetter, 256).unwrap();
	assert!(drained.still_queued.is_empty() && !drained.more, "precondition: one drain forgets the whole group");
	commit(&engine, &mut txn);

	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		None,
		"the drain must forget the group scoped join forget row"
	);
	assert_eq!(due_index_rows(&op, &mut txn), 0, "and remove the root due row that indexes it");
}

#[test]
fn forgotten_right_rows_enumerate_their_groups_left_side_once_not_once_each() {
	let one = left_scans_freeing_due_rights(20, 1);
	let four = left_scans_freeing_due_rights(21, 4);

	assert_eq!(
		one, 1,
		"exactly one left read: the composite key enumeration; the row forget probe vetoes the drain \
		 before the left side is read again"
	);
	assert_eq!(four, one, "four forgotten rights must not cost four enumerations of the same left side");
}

fn sequenced(keys: &[i32], numbers: &[u64], sequences: &[u64], at: DateTime) -> SideRows {
	let layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Sequence.name(), TypeSpec::bare(ValueType::Uint64)),
	]);
	let rows = keys
		.iter()
		.zip(numbers)
		.zip(sequences)
		.map(|((k, number), sequence)| {
			vec![
				("k", Value::Int32(*k)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(*number)),
				(SystemColumn::Time.name(), Value::DateTime(at)),
				(SystemColumn::Sequence.name(), Value::Uint64(*sequence)),
			]
		})
		.collect();
	side_rows_of(&layout, rows_of(&layout, rows))
}

fn column_names(layout: &RowLayout, diffs: &[Diff]) -> Vec<Vec<String>> {
	diffs.iter()
		.flat_map(|diff| diff.pre().into_iter().chain(diff.post()))
		.map(|rows| batch_column_names(layout, rows))
		.collect()
}

fn batch_column_names(layout: &RowLayout, rows: &[Row]) -> Vec<String> {
	let layout = rows_layout(layout, rows).unwrap();
	let holds_value = |name: &str| {
		let column = layout.columns().iter().find(|column| column.name == name);
		column.is_some_and(|column| {
			rows.is_empty() || rows.iter().any(|row| !matches!(row.value(column.slot), Value::None { .. }))
		})
	};
	layout.user_columns()
		.map(|column| column.name.clone())
		.chain(SystemColumn::ALL
			.into_iter()
			.filter(|system| holds_value(system.name()))
			.map(|system| system.name().to_string()))
		.collect()
}

fn carries_sequence(layout: &RowLayout, diffs: &[Diff]) -> bool {
	column_names(layout, diffs).iter().any(|names| names.iter().any(|name| name == SystemColumn::Sequence.name()))
}

#[test]
fn a_right_driven_update_emits_no_sequence() {
	let engine = TestEngine::new();
	let mut op = join(1, None, None);
	let mut txn = txn_at(&engine, 100);
	insert(&mut op, &mut txn, JoinSide::Left, &sequenced(&[7], &[1], &[11], at_millis(5_000)));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(5_000)));

	let out = update(
		&mut op,
		&mut txn,
		JoinSide::Right,
		&rows(&[7], &[100], at_millis(5_000)),
		&rows(&[7], &[100], at_millis(6_000)),
	);

	assert!(!out.is_empty(), "the right update must reach the joined row or this test proves nothing");
	let layout = output(&op);
	assert!(
		!carries_sequence(&layout, &out),
		"a joined row must never carry a sequence, got {:?}",
		column_names(&layout, &out)
	);
}

#[test]
fn a_left_driven_update_emits_no_sequence() {
	let engine = TestEngine::new();
	let mut op = join(1, None, None);
	let mut txn = txn_at(&engine, 100);
	insert(&mut op, &mut txn, JoinSide::Left, &sequenced(&[7], &[1], &[11], at_millis(5_000)));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(5_000)));

	let out = update(
		&mut op,
		&mut txn,
		JoinSide::Left,
		&sequenced(&[7], &[1], &[11], at_millis(5_000)),
		&sequenced(&[7], &[1], &[12], at_millis(6_000)),
	);

	assert!(!out.is_empty(), "the left update must reach the joined row or this test proves nothing");
	let layout = output(&op);
	assert!(
		!carries_sequence(&layout, &out),
		"a joined row must never carry a sequence, got {:?}",
		column_names(&layout, &out)
	);
}

#[test]
fn left_and_right_driven_updates_emit_one_column_set() {
	let engine = TestEngine::new();
	let mut op = join(1, None, None);
	let mut txn = txn_at(&engine, 100);
	insert(&mut op, &mut txn, JoinSide::Left, &sequenced(&[7], &[1], &[11], at_millis(5_000)));
	insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[100], at_millis(5_000)));

	let left = update(
		&mut op,
		&mut txn,
		JoinSide::Left,
		&sequenced(&[7], &[1], &[11], at_millis(5_000)),
		&sequenced(&[7], &[1], &[12], at_millis(6_000)),
	);
	let right = update(
		&mut op,
		&mut txn,
		JoinSide::Right,
		&rows(&[7], &[100], at_millis(5_000)),
		&rows(&[7], &[100], at_millis(7_000)),
	);

	let layout = output(&op);
	let mut sets = column_names(&layout, &left);
	sets.extend(column_names(&layout, &right));
	sets.dedup();
	assert_eq!(sets.len(), 1, "left and right driven output must share one column set, got {sets:?}");
}

#[test]
fn a_batched_slot_republish_emits_the_cells_the_per_key_path_emits() {
	let priced = |keys: &[i32], values: &[i32], numbers: &[u64], at: DateTime| {
		let layout = layout_of(&[
			("k", TypeSpec::bare(ValueType::Int32)),
			("v", TypeSpec::bare(ValueType::Int32)),
			(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
			(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
		]);
		let rows = keys
			.iter()
			.zip(values)
			.zip(numbers)
			.map(|((k, v), number)| {
				vec![
					("k", Value::Int32(*k)),
					("v", Value::Int32(*v)),
					(SystemColumn::RowNumbers.name(), Value::Uint64(*number)),
					(SystemColumn::Time.name(), Value::DateTime(at)),
				]
			})
			.collect();
		side_rows_of(&layout, rows_of(&layout, rows))
	};
	let cells = |layout: &RowLayout, emitted: &[Row], rows: &[usize]| -> Vec<(String, Vec<Value>)> {
		let layout = rows_layout(layout, emitted).unwrap();
		layout.columns()
			.iter()
			.map(|column| {
				(column.name.clone(), rows.iter().map(|&row| emitted[row].value(column.slot)).collect())
			})
			.collect()
	};
	let left_a = rows(&[1, 1], &[10, 11], at_millis(5_000));
	let left_b = rows(&[2], &[12], at_millis(9_000));
	let left_c = rows(&[3], &[13], at_millis(4_000));
	let slot_a = priced(&[1], &[100], &[50], at_millis(7_000));
	let slot_c = priced(&[3], &[300], &[51], at_millis(2_000));
	let with_right = |slot: &SideRows| {
		JoinOperator::new(
			JoinSideConfig {
				operator: OperatorId(1_019),
				exprs: parse_expression("k").expect("the left key parses"),
				layout: key_layout().user_layout().unwrap(),
			},
			JoinSideConfig {
				operator: OperatorId(2_019),
				exprs: parse_expression("k").expect("the right key parses"),
				layout: slot.layout().user_layout().unwrap(),
			},
			OperatorId(19),
			JoinType::Left,
			None,
			Routines::empty(),
			RuntimeContext::testing(0, 1),
			Emit::On,
			false,
			Some(JoinPick::latest()),
			None,
			None,
			JoinTime::Newer,
			Arc::new(FlowContext::default()),
		)
		.expect("the join operator must build")
	};

	let op = with_right(&slot_a);
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 100);
	let mut host = TxnHostContext::new(&mut txn, op.operator);
	let a = op.latest_columns(&mut host, &left_a, &[0, 1], Some(&slot_a), Identity::Mint).unwrap();
	let b = op.latest_columns(&mut host, &left_b, &[0], None, Identity::Mint).unwrap();
	let c = op.latest_columns(&mut host, &left_c, &[0], Some(&slot_c), Identity::Mint).unwrap();

	let op = with_right(&slot_a);
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 100);
	let mut host = TxnHostContext::new(&mut txn, op.operator);
	let left = merge_runs(vec![left_a, left_b, left_c], JoinSide::Left).unwrap();
	let slots = merge_runs(vec![slot_a, slot_c], JoinSide::Right).unwrap();
	let batched = op
		.latest_columns_slots(
			&mut host,
			&left,
			&[0, 1, 2, 3],
			&slots,
			&[Some(0), Some(0), None, Some(1)],
			Identity::Mint,
		)
		.unwrap();

	let layout = output(&op);
	assert_eq!(batched.fresh.len(), 4, "every left row is new to both paths, so all four must be fresh");
	for (part, rows, name) in [(&a.fresh, vec![0, 1], "a"), (&b.fresh, vec![2], "b"), (&c.fresh, vec![3], "c")] {
		let own: Vec<usize> = (0..part.len()).collect();
		assert_eq!(
			cells(&layout, &batched.fresh, &rows),
			cells(&layout, part, &own),
			"key {name} must emit the same cells batched and per key"
		);
	}
}

fn apply_left(op: &mut JoinOperator, txn: &mut DeferredTransaction, diff: Diff) -> Vec<Diff> {
	let change = Change::from_flow(
		OperatorId(op.operator.0 + 1_000),
		ChangeVersion::from(CommitVersion(100)),
		vec![diff],
		DateTime::default(),
	);
	let operator = op.operator;
	op.apply(&mut TxnHostContext::new(txn, operator), change).unwrap().diffs.iter().cloned().collect()
}

#[test]
fn a_left_insert_past_the_seal_never_reaches_the_join() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	txn.set_flow_watermark(at_millis(30_000));
	let late = rows(&[7], &[42], at_millis(5_000));

	let out = apply_left(&mut op, &mut txn, Diff::insert(late.rows()));

	assert!(out.is_empty(), "a sealed left insert must emit nothing, got {out:?}");
	let group = group_of(&hash_of(&op, JoinSide::Left, &late, 0));
	assert_eq!(join_forget_of(&op, &mut txn, group, JoinSide::Left, 42), None, "and must arm no forget entry");
}

#[test]
fn a_flow_watermark_falling_back_after_a_forget_pass_still_drops_the_forgotten_row() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let row = rows(&[7], &[42], at_millis(1_000));
	apply_left(&mut op, &mut txn, Diff::insert(row.rows()));
	fire(&mut op, &mut txn, at_millis(12_000));
	let group = group_of(&hash_of(&op, JoinSide::Left, &row, 0));
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		None,
		"the forget pass must have forgotten the row or this test proves nothing"
	);

	txn.set_flow_watermark(at_millis(3_000));
	let out = apply_left(&mut op, &mut txn, Diff::update(row.rows(), row.rows()));

	assert!(out.is_empty(), "an update of a forgotten row past the forget pass must be dropped, got {out:?}");
}

#[test]
fn a_row_exactly_at_the_first_admitted_instant_is_kept_and_one_nanosecond_earlier_is_dropped() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	txn.set_flow_watermark(at_millis(30_000));
	let first_admitted = DateTime::from_nanos(19_999_000_001);

	let kept = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[1], first_admitted).rows()));
	let dropped = apply_left(
		&mut op,
		&mut txn,
		Diff::insert(rows(&[8], &[2], DateTime::from_nanos(19_999_000_000)).rows()),
	);

	assert_eq!(kept.len(), 1, "a row at the first admitted instant must reach the output");
	assert!(dropped.is_empty(), "a row one nanosecond before it must be dropped, got {dropped:?}");
}

#[test]
fn a_row_without_a_time_is_an_error_naming_the_operator_that_sent_it() {
	// A join row without #time must fail loud and blame its sender, never pass through as unsealed.
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	txn.set_flow_watermark(at_millis(30_000));
	let layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::Time.name(), TypeSpec::optional(ValueType::DateTime)),
	]);
	let mixed = rows_of(
		&layout,
		vec![
			vec![
				("k", Value::Int32(7)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(1)),
				(
					SystemColumn::Time.name(),
					Value::None {
						inner: ValueType::DateTime,
					},
				),
			],
			vec![
				("k", Value::Int32(8)),
				(SystemColumn::RowNumbers.name(), Value::Uint64(2)),
				(SystemColumn::Time.name(), Value::DateTime(at_millis(5_000))),
			],
		],
	);

	let change = Change::from_flow(
		OperatorId(1_001),
		ChangeVersion::from(CommitVersion(100)),
		vec![Diff::insert(mixed)],
		DateTime::default(),
	);
	let operator = op.operator;
	let err = op
		.apply(&mut TxnHostContext::new(&mut txn, operator), change)
		.expect_err("a join input row without #time must be refused");

	assert_eq!(err.code, "FLOW_103", "expected FLOW_103, got {:?}: {}", err.code, err.message);
	assert!(
		err.message.contains("operator 1001") && err.message.contains("row 1 "),
		"the error must name the sending operator and the untimed row: {}",
		err.message
	);
}

#[test]
fn a_join_without_a_drop_never_drops_an_old_row() {
	let engine = TestEngine::new();
	let mut op = join(1, None, None);
	let mut txn = txn_at(&engine, 100);
	txn.set_flow_watermark(at_millis(300_000));

	let out = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[1], at_millis(1_000)).rows()));

	assert_eq!(out.len(), 1, "a join with no drop must keep every row, got {out:?}");
}

#[test]
fn a_left_remove_past_the_seal_is_dropped_even_before_its_forget_runs() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let row = rows(&[7], &[42], at_millis(5_000));
	assert_eq!(apply_left(&mut op, &mut txn, Diff::insert(row.rows())).len(), 1, "precondition: the row publishes");
	txn.set_flow_watermark(at_millis(30_000));

	let out = apply_left(&mut op, &mut txn, Diff::remove(row.rows()));

	assert!(out.is_empty(), "a remove past the seal must be dropped, got {out:?}");
}

#[test]
fn each_join_seal_reason_counts_only_its_own_kind() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let live = rows(&[7], &[42], at_millis(5_000));
	apply_left(&mut op, &mut txn, Diff::insert(live.rows()));
	txn.set_flow_watermark(at_millis(30_000));

	apply_left(&mut op, &mut txn, Diff::insert(rows(&[8, 9], &[43, 44], at_millis(1_000)).rows()));
	apply_left(&mut op, &mut txn, Diff::update(live.rows(), live.rows()));
	apply_left(&mut op, &mut txn, Diff::remove(live.rows()));

	assert_eq!(op.sealed_inserts.total(), 2, "two sealed inserts in one batch");
	assert_eq!(op.sealed_updates.total(), 1, "one sealed update");
	assert_eq!(op.sealed_removes.total(), 1, "one sealed remove");
}

#[test]
fn a_join_without_a_drop_reports_no_seal_drop_reasons() {
	let op = join(1, None, None);

	assert_eq!(op.sample().expect("a join reports a sample").drops, DropCounts::default());
}

#[test]
fn the_join_sample_reports_its_seal_drops_by_reason() {
	let engine = TestEngine::new();
	let mut op = join(1, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let live = rows(&[7], &[42], at_millis(5_000));
	let all = rows(&[7, 5, 6], &[42, 40, 41], at_millis(5_000));
	apply_left(&mut op, &mut txn, Diff::insert(all.rows()));
	txn.set_flow_watermark(at_millis(30_000));

	apply_left(&mut op, &mut txn, Diff::insert(rows(&[8, 9], &[43, 44], at_millis(1_000)).rows()));
	apply_left(&mut op, &mut txn, Diff::update(live.rows(), live.rows()));
	apply_left(&mut op, &mut txn, Diff::remove(all.rows()));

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
fn a_side_with_a_drop_shorter_than_its_forget_refuses_late_rows_and_keeps_stored_rows_until_the_forget() {
	let engine = TestEngine::new();
	let mut op = join(30, Some(seconds(3_600)), None).with_drop(Some(seconds(20)), None);
	let mut txn = txn_at(&engine, 100);
	let stored = rows(&[7], &[42], at_millis(1_000_000));
	apply_left(&mut op, &mut txn, Diff::insert(stored.rows()));
	let group = group_of(&hash_of(&op, JoinSide::Left, &stored, 0));
	txn.set_flow_watermark(at_millis(2_800_000));

	let late = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[43], at_millis(2_770_000)).rows()));
	fire(&mut op, &mut txn, at_millis(2_800_000));
	let paired = insert(&mut op, &mut txn, JoinSide::Right, &rows(&[7], &[99], at_millis(2_800_000)));

	assert!(late.is_empty(), "a change 30s behind the watermark is past the 20s drop, got {late:?}");
	assert_eq!(op.sealed_inserts.total(), 1, "the refused change must be counted");
	assert_eq!(op.seal_span(), Some(seconds(20)), "the hold is the drop, never the forget");
	assert!(!paired.is_empty(), "a stored row 30 minutes old must still pair inside its forget");
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "and must not be freed by the drop");
	assert_eq!(
		join_forget_of(&op, &mut txn, group, JoinSide::Left, 42),
		Some(at_millis(4_600_001)),
		"the forget entry is event time + forget + the strict gate step"
	);

	fire(&mut op, &mut txn, at_millis(4_600_001));

	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 0, "the row is freed once its forget is due");
}

#[test]
fn a_side_with_only_a_drop_refuses_late_rows_and_never_arms_a_stored_row() {
	let engine = TestEngine::new();
	let mut op = join(31, None, None).with_drop(Some(seconds(20)), None);
	let mut txn = txn_at(&engine, 100);
	let stored = rows(&[7], &[42], at_millis(5_000));
	apply_left(&mut op, &mut txn, Diff::insert(stored.rows()));
	let group = group_of(&hash_of(&op, JoinSide::Left, &stored, 0));
	txn.set_flow_watermark(at_millis(30_000));

	let late = apply_left(&mut op, &mut txn, Diff::insert(rows(&[7], &[43], at_millis(5_000)).rows()));

	assert!(late.is_empty(), "a row 25s behind the watermark is past the 20s drop, got {late:?}");
	assert_eq!(op.sealed_inserts.total(), 1, "the refused row must be counted");
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "the stored row stays");
	assert_eq!(join_forget_of(&op, &mut txn, group, JoinSide::Left, 42), None, "no forget entry is armed");
	assert_eq!(armed_timers(&op, &mut txn), 0, "and no forget pass timer is armed");
}

#[test]
fn one_fire_frees_one_batch_and_re_arms_until_every_due_row_is_gone() {
	// Without the stop a burst empties in one commit; without the re-arm its tail is never freed.
	let engine = TestEngine::new();
	let mut op = join(3, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let due: Vec<u64> = (1..=FORGET_PASS_BATCH as u64 + 1).collect();
	insert(&mut op, &mut txn, JoinSide::Left, &rows(&vec![7; due.len()], &due, at_millis(5_000)));
	let late = rows(&[7], &[10_000], at_millis(30_000));
	insert(&mut op, &mut txn, JoinSide::Left, &late);
	let group = group_of(&hash_of(&op, JoinSide::Left, &late, 0));
	let armed = |op: &JoinOperator, txn: &mut DeferredTransaction| {
		TimerWheel::armed(op.operator, txn, TimerKind::ForgetPass, &JoinOperator::timer_key()).unwrap()
	};

	fire(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 2, "one fire frees exactly one batch");
	assert_eq!(armed(&op, &mut txn), Some(at_millis(15_001)), "and re-arms at the instant it left unfinished");

	fire(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "the next fire frees the tail");
	assert_eq!(join_forget_of(&op, &mut txn, group, JoinSide::Left, 10_000), Some(at_millis(40_001)));
	assert_eq!(armed(&op, &mut txn), Some(at_millis(40_001)), "and the timer moves on to the next due row");
}

#[test]
fn a_group_emptied_across_two_fires_is_forgotten_only_by_the_last() {
	// Forgetting the group on the first fire drops the rows the second fire still has to free.
	let engine = TestEngine::new();
	let mut op = join(3, Some(seconds(10)), None);
	let mut txn = txn_at(&engine, 100);
	let due: Vec<u64> = (1..=FORGET_PASS_BATCH as u64 + 1).collect();
	let all = rows(&vec![7; due.len()], &due, at_millis(5_000));
	insert(&mut op, &mut txn, JoinSide::Left, &all);
	let group = group_of(&hash_of(&op, JoinSide::Left, &all, 0));

	fire(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(side_rows(&op, &mut txn, group, JoinSide::Left), 1, "the tail keeps its row");

	fire(&mut op, &mut txn, at_millis(15_001));
	assert_eq!(group_rows(&op, &mut txn, group), 0, "the last fire leaves nothing of the group");
	assert_eq!(armed_timers(&op, &mut txn), 0, "and no timer");
}

type JoinKind = (JoinType, Emit, Option<JoinPick>);

fn join_kinds() -> Vec<JoinKind> {
	let mut kinds = Vec::new();
	for join_type in [JoinType::Left, JoinType::Inner] {
		for emit in [Emit::On, Emit::Off] {
			for pick in [None, Some(JoinPick::latest())] {
				kinds.push((join_type, emit, pick));
			}
		}
	}
	kinds
}

fn join_of(kind: &JoinKind, left_forget: Option<Duration>, right_forget: Option<Duration>) -> JoinOperator {
	let (join_type, emit, pick) = kind.clone();
	let latest = pick.is_some();
	let mut op = join_with(30, emit, pick, left_forget, right_forget);
	op.strategy = JoinStrategy::from(join_type, latest);
	op
}

#[derive(Clone)]
enum Step {
	Insert(JoinSide, Vec<(i32, u64)>, i64),
	Remove(JoinSide, Vec<(i32, u64)>, i64),
	Update(JoinSide, Vec<(i32, i32, u64)>, i64, i64),
	Replace(Vec<(i32, u64)>, i64, i64),
}

fn keyed(pairs: &[(i32, u64)], at: i64) -> SideRows {
	let (keys, numbers): (Vec<i32>, Vec<u64>) = pairs.iter().copied().unzip();
	rows(&keys, &numbers, at_millis(at))
}

fn by_key(pairs: &[(i32, u64)]) -> Vec<Vec<(i32, u64)>> {
	let mut split: Vec<Vec<(i32, u64)>> = Vec::new();
	for pair in pairs {
		match split.iter_mut().find(|group| group[0].0 == pair.0) {
			Some(group) => group.push(*pair),
			None => split.push(vec![*pair]),
		}
	}
	split
}

impl Step {
	fn one_key_at_a_time(&self) -> Vec<Step> {
		match self {
			Step::Insert(side, pairs, at) => {
				by_key(pairs).into_iter().map(|pairs| Step::Insert(*side, pairs, *at)).collect()
			}
			Step::Remove(side, pairs, at) => {
				by_key(pairs).into_iter().map(|pairs| Step::Remove(*side, pairs, *at)).collect()
			}
			Step::Update(side, moves, from, to) => {
				moves.iter().map(|row| Step::Update(*side, vec![*row], *from, *to)).collect()
			}
			Step::Replace(pairs, from, to) => {
				by_key(pairs).into_iter().map(|pairs| Step::Replace(pairs, *from, *to)).collect()
			}
		}
	}

	fn run(&self, op: &mut JoinOperator, txn: &mut DeferredTransaction) -> Vec<Diff> {
		match self {
			Step::Insert(side, pairs, at) => insert(op, txn, *side, &keyed(pairs, *at)),
			Step::Remove(side, pairs, at) => remove(op, txn, *side, &keyed(pairs, *at)),
			Step::Update(side, moves, from, to) => {
				let pre: Vec<(i32, u64)> =
					moves.iter().map(|(pre, _, number)| (*pre, *number)).collect();
				let post: Vec<(i32, u64)> =
					moves.iter().map(|(_, post, number)| (*post, *number)).collect();
				update(op, txn, *side, &keyed(&pre, *from), &keyed(&post, *to))
			}
			Step::Replace(pairs, from, to) => {
				let (pre, post) = (keyed(pairs, *from), keyed(pairs, *to));
				if !op.strategy.coalesces_right_replace(op.ignores_right_changes()) {
					let mut out = Vec::new();
					for pairs in by_key(pairs) {
						out.extend(remove(op, txn, JoinSide::Right, &keyed(&pairs, *from)));
						out.extend(insert(op, txn, JoinSide::Right, &keyed(&pairs, *to)));
					}
					return out;
				}
				let mut state = JoinState::new(Vec::new(), Vec::new());
				let mut out = Vec::new();
				let operator = op.operator;
				op.apply_join_replace(
					&mut TxnHostContext::new(txn, operator),
					&pre,
					&post,
					&mut state,
					&mut out,
				)
				.unwrap();
				out
			}
		}
	}
}

fn every_step() -> Vec<Step> {
	let many = |key: i32, first: u64| (first..first + 40).map(move |number| (key, number));
	let left: Vec<(i32, u64)> =
		[(1, 1), (2, 2), (1, 3), (3, 4), (4, 5), (5, 6)].into_iter().chain(many(6, 1_000)).collect();
	let right: Vec<(i32, u64)> =
		[(1, 101), (2, 102), (3, 103), (6, 106), (8, 108)].into_iter().chain(many(7, 2_000)).collect();
	vec![
		Step::Insert(JoinSide::Left, left, 1_000),
		Step::Insert(JoinSide::Right, right, 2_000),
		Step::Insert(JoinSide::Left, vec![(7, 7), (8, 8), (9, 9)], 2_500),
		Step::Update(JoinSide::Right, vec![(1, 1, 101), (2, 2, 102), (6, 6, 106)], 2_000, 3_000),
		Step::Insert(JoinSide::Right, vec![(1, 201), (2, 202), (4, 204)], 4_000),
		Step::Update(JoinSide::Left, vec![(1, 2, 1), (2, 3, 2), (3, 1, 4), (4, 4, 5)], 1_000, 4_500),
		Step::Replace(vec![(1, 201), (2, 202), (3, 103), (4, 204)], 4_000, 5_000),
		Step::Update(JoinSide::Right, vec![(1, 9, 201), (3, 5, 103)], 5_000, 6_000),
		Step::Remove(JoinSide::Right, vec![(2, 202), (4, 204), (6, 106)], 5_000),
		Step::Remove(JoinSide::Left, vec![(2, 1), (3, 2), (1, 4), (6, 1_000), (7, 7)], 4_500),
	]
}

fn emitted(op: &JoinOperator, diffs: &[Diff]) -> Vec<(Option<Vec<Value>>, Option<Vec<Value>>)> {
	let layout = output(op);
	let values = |rows: &[Row], index: usize| -> Vec<Value> {
		layout.columns()
			.iter()
			.flat_map(|column| row_values(&layout, from_ref(&rows[index]), &column.name))
			.collect()
	};
	diffs.iter()
		.flat_map(|diff| {
			let count = diff.pre().or(diff.post()).expect("a diff carries rows").len();
			(0..count)
				.map(|index| {
					(
						diff.pre().map(|rows| values(rows, index)),
						diff.post().map(|rows| values(rows, index)),
					)
				})
				.collect::<Vec<_>>()
		})
		.collect()
}

fn stored_state(op: &JoinOperator, txn: &mut DeferredTransaction) -> Vec<(EncodedKey, EncodedBytes)> {
	scan_operator(txn, op.operator).into_iter().map(|item| (item.key.encode(), item.bytes)).collect()
}

#[test]
fn every_join_kind_answers_many_keys_at_once_like_one_key_at_a_time() {
	// One key at a time is never prefetched, so any row lost, stale or doubled by the batch shows up as a
	// difference.
	for kind in join_kinds() {
		let run = |split: bool| {
			let engine = TestEngine::new();
			let mut op = join_of(&kind, None, None);
			let mut seen = Vec::new();
			for (index, step) in every_step().into_iter().enumerate() {
				let mut txn = txn_at(&engine, 100 + index as u64);
				let steps = match split {
					true => step.one_key_at_a_time(),
					false => vec![step],
				};
				let mut out = Vec::new();
				for step in steps {
					let diffs = step.run(&mut op, &mut txn);
					out.extend(emitted(&op, &diffs));
				}
				commit(&engine, &mut txn);
				let mut txn = txn_at(&engine, 100 + index as u64);
				seen.push((out, stored_state(&op, &mut txn)));
			}
			seen
		};
		let together = run(false);
		let alone = run(true);
		for (index, (together, alone)) in together.iter().zip(&alone).enumerate() {
			assert_eq!(together.0, alone.0, "{kind:?} emitted different rows at step {index}");
			assert_eq!(together.1, alone.1, "{kind:?} stored different state at step {index}");
		}
		assert!(
			together.iter().any(|(out, _)| !out.is_empty()),
			"{kind:?} emitted nothing, so nothing was compared"
		);
	}
}

fn pages_of_a_right_replace(kind: &JoinKind, keys: i32) -> u64 {
	let engine = TestEngine::new();
	let mut op = join_of(kind, None, None);
	let mut txn = txn_at(&engine, 100);
	let left: Vec<(i32, u64)> = (1..=keys).map(|key| (key, key as u64)).collect();
	let right: Vec<(i32, u64)> = (1..=keys).map(|key| (key, 100 + key as u64)).collect();
	Step::Insert(JoinSide::Right, right.clone(), 1_000).run(&mut op, &mut txn);
	Step::Insert(JoinSide::Left, left, 1_000).run(&mut op, &mut txn);
	commit(&engine, &mut txn);

	let mut txn = txn_at(&engine, 101);
	let moves = right.iter().map(|(key, number)| (*key, *key, *number)).collect();
	let pages = PageRequests::sample();
	Step::Update(JoinSide::Right, moves, 1_000, 2_000).run(&mut op, &mut txn);
	pages.since()
}

#[test]
fn a_right_change_over_more_keys_costs_no_more_state_reads() {
	// One read per key is what makes a slow slice, so every key past the second must be free.
	let mut failed = Vec::new();
	for kind in join_kinds() {
		let presence_checks = match kind {
			(JoinType::Left, Emit::On, None) => 2,
			_ => 0,
		};
		let few = pages_of_a_right_replace(&kind, 2);
		let many = pages_of_a_right_replace(&kind, 2 + EXTRA as i32);
		if many > few + presence_checks * TIERS * EXTRA {
			failed.push(format!("{kind:?}: {few} pages for 2 keys, {many} for 7"));
		}
	}
	assert!(failed.is_empty(), "these kinds still read per key:\n{}", failed.join("\n"));
}

#[test]
fn a_change_reads_ahead_only_the_sides_its_strategy_reads() {
	// A missing side brings back one read per key; an extra side reads rows nobody asks for.
	for join_type in [JoinType::Left, JoinType::Inner] {
		for (latest, ignores_right_changes, on_left, on_right) in [
			(true, false, &[JoinSide::Right][..], &[JoinSide::Left, JoinSide::Right][..]),
			(true, true, &[JoinSide::Right][..], &[JoinSide::Right][..]),
			(false, false, &[JoinSide::Right][..], &[JoinSide::Left][..]),
			(false, true, &[JoinSide::Right][..], &[][..]),
		] {
			let strategy = JoinStrategy::from(join_type, latest);
			assert_eq!(strategy.prefetched_sides(JoinSide::Left, ignores_right_changes), on_left);
			assert_eq!(strategy.prefetched_sides(JoinSide::Right, ignores_right_changes), on_right);
		}
	}
}

fn fire_over_due_rights(keys: i32) -> (u64, Vec<(EncodedKey, EncodedBytes)>, JoinOperator, TestEngine) {
	let engine = TestEngine::new();
	let mut op = join(31, Some(seconds(3_600)), Some(seconds(10)));
	let mut txn = txn_at(&engine, 100);
	let left: Vec<(i32, u64)> = (1..=keys).map(|key| (key, key as u64)).collect();
	let right: Vec<(i32, u64)> = (1..=keys).map(|key| (key, 100 + key as u64)).collect();
	Step::Insert(JoinSide::Left, left, 5_000).run(&mut op, &mut txn);
	Step::Insert(JoinSide::Right, right, 9_000).run(&mut op, &mut txn);
	commit(&engine, &mut txn);

	let mut txn = txn_at(&engine, 101);
	let pages = PageRequests::sample();
	fire(&mut op, &mut txn, at_millis(19_001));
	let pages = pages.since();
	commit(&engine, &mut txn);
	let mut txn = txn_at(&engine, 102);
	let state = stored_state(&op, &mut txn);
	(pages, state, op, engine)
}

#[test]
fn a_forget_pass_over_many_keys_frees_every_due_row_and_keeps_the_rest() {
	// A group emptied from stale memory loses its left row; one judged full forever is never freed.
	let (_, _, mut op, engine) = fire_over_due_rights(7);
	let mut txn = txn_at(&engine, 103);
	let left = keyed(&(1..=7).map(|key| (key, key as u64)).collect::<Vec<_>>(), 5_000);
	let groups: Vec<GroupId> = (0..7).map(|index| group_of(&hash_of(&op, JoinSide::Left, &left, index))).collect();
	for group in &groups {
		assert_eq!(side_rows(&op, &mut txn, *group, JoinSide::Right), 0);
		assert_eq!(side_rows(&op, &mut txn, *group, JoinSide::Left), 1);
	}

	fire(&mut op, &mut txn, at_millis(3_605_001));
	for group in &groups {
		assert_eq!(group_rows(&op, &mut txn, *group), 0, "a group with no rows left must be forgotten whole");
	}
}

#[test]
fn a_forget_pass_reads_the_left_sides_of_all_due_keys_together() {
	// Only the row forget probe may stay per key; the left side must never be read once per key.
	let few = fire_over_due_rights(2).0;
	let many = fire_over_due_rights(7).0;
	assert!(many <= few + 5 * TIERS, "{few} pages for 2 keys, {many} for 7");
}
