// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	actors::pending::PendingWrite,
	common::{ChangeVersion, CommitVersion},
	delta::RemoveVisibility,
	interface::{
		catalog::{
			column::{Column as CatalogColumn, ColumnIndex, view_layout},
			dictionary::Dictionary,
			id::{
				column::ColumnId,
				object::{NamespaceId, ViewId},
			},
			namespace::Namespace,
			object::ObjectId,
			partition::PartitionColumn,
			ringbuffer::EvictionVisibility,
			view::{RingBufferView, ViewKind},
		},
		change::{Change, Diff},
		resolved::ResolvedNamespace,
		store::WalkStep,
	},
	key::{
		any::TaggedKey,
		operator::state::group_key::GroupStateRange,
		partition::PartitionKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
	partition::partition_of_exact_values,
	state::{timer::TimerKind, typed::SuffixBytes},
};
use reifydb_runtime::context::{
	clock::{Clock, MockClock},
	spawner::Spawner,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::{layout_of, row_values as values_of, rows_of as row_values};
use reifydb_transaction::multi::RangeScope;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		duration::Duration,
		identity::IdentityId,
		system_columns::SystemColumn,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;
use crate::{
	operator::{
		OperatorOutput,
		sink::{
			DurableSink,
			row_ttl::RowTtl,
			tests::{emit_sym_column, emit_syms, rendered_emits},
		},
	},
	timer::Timer,
	transaction::{
		FlowTransaction, deferred::tests::StorageCounts, operator_queue::OperatorQueueExtension,
		scope::scoped_key, substrate::tests::persist, tests::FlowTxn,
	},
};

const RB: StorageId = StorageId::View(ViewId(1));
const T0: i64 = 1_000_000_000_000;
const HOUR: i64 = 3_600 * 1_000_000_000;
const AFTER: i64 = T0 + HOUR + 1_000_000_000;

fn hour_ttl() -> Duration {
	Duration::from_hours(1).expect("one hour is representable")
}

fn view_def(partitioned: bool) -> View {
	let mut columns = Vec::new();
	if partitioned {
		columns.push(CatalogColumn {
			id: ColumnId(1),
			name: "base".to_string(),
			constraint: TypeConstraint::of(ValueType::Utf8),
			properties: vec![],
			index: ColumnIndex(0),
			auto_increment: false,
			dictionary_id: None,
		});
	}
	columns.push(CatalogColumn {
		id: ColumnId(2),
		name: "n".to_string(),
		constraint: TypeConstraint::of(ValueType::Int32),
		properties: vec![],
		index: ColumnIndex(if partitioned {
			1
		} else {
			0
		}),
		auto_increment: false,
		dictionary_id: None,
	});
	View::RingBuffer(RingBufferView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "rb".to_string(),
		kind: ViewKind::Deferred,
		columns,
		primary_key: None,
		partition_by: if partitioned {
			vec![PartitionColumn::stored("base")]
		} else {
			Vec::new()
		},
		capacity: 100,
		sort: vec![],
	})
}

fn build_op(partitioned: bool, ttl: Option<Duration>) -> SinkRingBufferViewOperator {
	build_op_with(partitioned, ttl, EvictionVisibility::Silent)
}

fn build_op_with(partitioned: bool, ttl: Option<Duration>, eviction: EvictionVisibility) -> SinkRingBufferViewOperator {
	let view = view_def(partitioned);
	let resolved = ResolvedView::new(
		Fragment::internal("rb"),
		ResolvedNamespace::new(Fragment::internal("test"), Namespace::system()),
		view.clone(),
	);
	let partition_by = if partitioned {
		vec![PartitionColumn::stored("base")]
	} else {
		Vec::new()
	};
	let op = SinkRingBufferViewOperator::new(
		OperatorId(1),
		resolved,
		100,
		partition_by,
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(input_layout(partitioned)));
	match ttl {
		Some(ttl) => op.with_row_ttl(RowTtl::new(OperatorId(1), view.id(), ttl, eviction, partitioned)),
		None => op,
	}
}

fn deferred_txn(engine: &TestEngine) -> DeferredTransaction {
	engine.flow_txn().clock_millis(0).deferred()
}

fn commit_flow_pending(engine: &TestEngine, txn: &mut DeferredTransaction) {
	let pending = txn.take_pending();
	let mut cmd = engine.begin_command(IdentityId::system()).unwrap();
	for (key, pw) in pending.rows_ordered() {
		let key = TaggedKey::decode(key).unwrap();
		match pw {
			PendingWrite::Set(v) => cmd.set(vec![(key.clone(), v.clone())]).unwrap(),
			PendingWrite::Remove {
				announce: RemoveVisibility::Announced,
			} => cmd.remove(vec![(key.clone(), None)]).unwrap(),
			PendingWrite::Remove {
				announce: RemoveVisibility::Unobserved,
			} => cmd.remove_unobserved(&key).unwrap(),
			PendingWrite::Remove {
				announce: RemoveVisibility::Silent,
			} => cmd.remove_silent(vec![key.clone()]).unwrap(),
		};
	}
	cmd.commit().unwrap();
	persist(&engine.inner().operator_state(), &pending);
}

fn input_layout(partitioned: bool) -> RowLayout {
	let mut columns = Vec::new();
	if partitioned {
		columns.push(("base", TypeSpec::bare(ValueType::Utf8)));
	}
	columns.extend(stamped_columns());
	layout_of(&columns)
}

fn columns_at(partitioned: bool, rows: &[(&str, i32)], first_source_rn: u64, time: i64) -> Vec<Row> {
	let at = DateTime::from_nanos(time);
	let layout = input_layout(partitioned);
	let values = rows
		.iter()
		.enumerate()
		.map(|(i, (base, n))| {
			let mut row = Vec::new();
			if partitioned {
				row.push(("base", Value::Utf8(base.to_string())));
			}
			row.extend(stamped_values(*n, first_source_rn + i as u64, at));
			row
		})
		.collect();
	row_values(&layout, values)
}

fn stamped_columns() -> Vec<(&'static str, TypeSpec)> {
	vec![
		("n", TypeSpec::bare(ValueType::Int32)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]
}

fn stamped_values(n: i32, rn: u64, at: DateTime) -> Vec<(&'static str, Value)> {
	vec![
		("n", Value::Int32(n)),
		(SystemColumn::RowNumbers.name(), Value::Uint64(rn)),
		(SystemColumn::CreatedAt.name(), Value::DateTime(at)),
		(SystemColumn::UpdatedAt.name(), Value::DateTime(at)),
		(SystemColumn::Time.name(), Value::DateTime(at)),
	]
}

fn insert(
	engine: &TestEngine,
	op: &mut SinkRingBufferViewOperator,
	partitioned: bool,
	rows: &[(&str, i32)],
	first_source_rn: u64,
) -> CommitVersion {
	insert_at(engine, op, partitioned, rows, first_source_rn, T0)
}

fn insert_at(
	engine: &TestEngine,
	op: &mut SinkRingBufferViewOperator,
	partitioned: bool,
	rows: &[(&str, i32)],
	first_source_rn: u64,
	time: i64,
) -> CommitVersion {
	let mut txn = deferred_txn(engine);
	op.apply(
		&mut txn,
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![Diff::insert(columns_at(partitioned, rows, first_source_rn, time))],
			DateTime::from_nanos(time),
		),
	)
	.unwrap();
	commit_flow_pending(engine, &mut txn);
	engine.current_version().unwrap()
}

fn fire(
	engine: &TestEngine,
	op: &mut SinkRingBufferViewOperator,
	partition_values: &[Value],
	at: i64,
) -> Option<OperatorOutput> {
	let mut txn = deferred_txn(engine);
	let key = op.row_ttl.as_ref().map_or_else(
		|| EncodedKey::new(Vec::new()),
		|row_ttl| row_ttl.timer_key(&partition_of_values(partition_values)),
	);
	let out = op
		.on_timer(
			&mut txn,
			Timer {
				due: DateTime::from_nanos(at),
				kind: TimerKind::RowTtl,
				key,
			},
		)
		.unwrap();
	commit_flow_pending(engine, &mut txn);
	out
}

#[allow(clippy::disallowed_methods)]
fn partition_of_values(values: &[Value]) -> Option<Partition> {
	(!values.is_empty()).then(|| partition_of_exact_values(values).unwrap())
}

fn keyspace_count(
	engine: &TestEngine,
	op: &SinkRingBufferViewOperator,
	keyspace: KeyspaceId,
	partition: Option<Partition>,
) -> usize {
	let mut txn = deferred_txn(engine);
	let (start, end) = match partition {
		None => (Bound::Unbounded, Bound::Unbounded),
		Some(partition) => {
			let at = |row: u64| PartitionedRingbufferEntryKey {
				partition: Asc(partition.clone()),
				row: Asc(RowNumber(row)),
			};
			(Bound::Included(at(0).to_suffix_bytes()), Bound::Included(at(u64::MAX).to_suffix_bytes()))
		}
	};
	let range = GroupStateRange::Keyspace {
		group: GroupId::ROOT,
		keyspace,
		start,
		end,
	};
	txn.range(range.for_operator(op.operator), RangeScope::All, WalkStep::of(1024))
		.collect::<Result<Vec<_>, ValueError>>()
		.unwrap()
		.len()
}

#[test]
#[allow(clippy::disallowed_methods)]
fn every_ringbuffer_state_key_lives_in_the_root_group_in_its_own_keyspace() {
	let op = build_op(true, None);
	let partition = partition_of_exact_values(&[Value::Utf8("sol".to_string())]).unwrap();

	for (key, expected) in [
		(op.forward_key(RowNumber(42)), KeyspaceId::RINGBUFFER_FORWARD),
		(op.row_entry_key(None, RowNumber(42)), KeyspaceId::RINGBUFFER_ENTRY),
		(op.meta_key(None), KeyspaceId::RINGBUFFER_META),
		(op.row_entry_key(Some(partition.clone()), RowNumber(42)), KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY),
		(op.meta_key(Some(partition)), KeyspaceId::PARTITIONED_RINGBUFFER_META),
	] {
		let (group, keyspace, _) = OperatorStateKey::decode_inner(key.as_bytes())
			.expect("a ringbuffer state key must decode as a structured operator-state key");
		assert_eq!(group, GroupId::ROOT, "ringbuffer state must not live inside a forgettable group");
		assert_eq!(keyspace, expected);
	}
}

fn row_entry_count(engine: &TestEngine, op: &SinkRingBufferViewOperator, values: &[Value]) -> usize {
	match partition_of_values(values) {
		None => keyspace_count(engine, op, KeyspaceId::RINGBUFFER_ENTRY, None),
		partition => keyspace_count(engine, op, KeyspaceId::PARTITIONED_RINGBUFFER_ENTRY, partition),
	}
}

fn forward_count(engine: &TestEngine, op: &SinkRingBufferViewOperator) -> usize {
	keyspace_count(engine, op, KeyspaceId::RINGBUFFER_FORWARD, None)
}

fn metadata(engine: &TestEngine, values: &[Value]) -> Option<RingBufferMetadata> {
	let mut txn = deferred_txn(engine);
	let key = RingBufferMetadataKey::encoded_of(RB, partition_of_values(values));
	txn.get(&[key])
		.unwrap()
		.pop()
		.flatten()
		.map(|row| decode_ringbuffer_metadata(EncodedPodRow::view(&row)).unwrap())
}

fn base(value: &str) -> Vec<Value> {
	vec![Value::Utf8(value.to_string())]
}

#[test]
fn a_row_ttl_timer_is_a_noop_when_ttl_disabled() {
	let engine = TestEngine::new();
	let mut op = build_op(true, None);
	insert(&engine, &mut op, true, &[("us", 1), ("us", 2)], 1);

	let out = fire(&engine, &mut op, &base("us"), AFTER);
	assert!(out.is_none(), "a ttl-less ring buffer must never evict on a timer");
	assert_eq!(row_entry_count(&engine, &op, &base("us")), 2, "no row-entry state may be forgotten");
	assert_eq!(metadata(&engine, &base("us")).unwrap().count, 2);
}

#[test]
fn a_timer_that_fires_before_anything_expires_evicts_nothing() {
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));
	insert(&engine, &mut op, true, &[("us", 1), ("us", 2)], 1);

	let out = fire(&engine, &mut op, &base("us"), T0);
	assert!(out.is_none());
	assert_eq!(
		row_entry_count(&engine, &op, &base("us")),
		2,
		"an output watermark younger than row time plus ttl may evict nothing"
	);
	assert_eq!(metadata(&engine, &base("us")).unwrap().count, 2);
}

#[test]
fn expired_partition_state_is_fully_forgotten_and_active_partition_survives() {
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));

	insert_at(&engine, &mut op, true, &[("us", 1), ("us", 2)], 1, T0);
	insert_at(&engine, &mut op, true, &[("eu", 3), ("eu", 4)], 3, AFTER);

	let out = fire(&engine, &mut op, &base("us"), AFTER);
	assert!(out.is_some(), "an eviction that forgets real rows must still advance the operator's output watermark");

	assert!(metadata(&engine, &base("us")).is_none(), "the fully expired partition must lose its metadata key");
	assert_eq!(row_entry_count(&engine, &op, &base("us")), 0, "its row entries must be gone");

	let eu = metadata(&engine, &base("eu")).expect("the fresh partition keeps its metadata");
	assert_eq!(eu.count, 2, "the fresh partition must be untouched");
	assert_eq!(row_entry_count(&engine, &op, &base("eu")), 2);
	assert_eq!(forward_count(&engine, &op), 2, "only the two surviving eu forward mappings remain");
}

#[test]
fn ttl_expiry_forgets_state_but_never_announces_downstream() {
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));

	insert_at(&engine, &mut op, true, &[("us", 1), ("us", 2)], 1, T0);
	insert_at(&engine, &mut op, true, &[("eu", 3), ("eu", 4)], 3, AFTER);

	let mut txn = deferred_txn(&engine);
	let key = op.row_ttl.as_ref().unwrap().timer_key(&partition_of_values(&base("us")));
	let out = op
		.on_timer(
			&mut txn,
			Timer {
				due: DateTime::from_nanos(AFTER),
				kind: TimerKind::RowTtl,
				key,
			},
		)
		.unwrap();
	let row_writes: Vec<PendingWrite> = txn
		.pending
		.rows_ordered()
		.filter(|(key, _)| {
			matches!(
				TaggedKey::decode(key),
				Some(TaggedKey::Row(RowKey {
					storage: RB,
					..
				})) | Some(TaggedKey::PartitionedRow(PartitionedRowKey {
					storage: RB,
					..
				}))
			)
		})
		.map(|(_, write)| write.clone())
		.collect();
	let emitted = txn.emitted;
	commit_flow_pending(&engine, &mut txn);

	assert!(out.is_some(), "forgetting real rows must still advance the operator's output watermark");
	assert!(!emitted, "ttl expiry must never mark the transaction as having emitted output");
	assert!(!row_writes.is_empty(), "ttl expiry must remove the expired rows");
	assert!(
		row_writes.iter().all(|write| matches!(
			write,
			PendingWrite::Remove {
				announce: RemoveVisibility::Unobserved
			}
		)),
		"ttl expiry must remove rows unobserved so no downstream view sees them: {row_writes:?}"
	);
	assert!(metadata(&engine, &base("us")).is_none(), "the expired partition's state is still forgotten");
}

#[test]
fn partial_expiry_decrements_count_and_moves_the_head() {
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));

	insert_at(&engine, &mut op, true, &[("us", 1), ("us", 2)], 1, T0);
	insert_at(&engine, &mut op, true, &[("us", 3), ("us", 4)], 3, AFTER);

	let before = metadata(&engine, &base("us")).unwrap();
	assert_eq!(before.count, 4);

	fire(&engine, &mut op, &base("us"), AFTER);

	let after = metadata(&engine, &base("us")).expect("partition still has survivors");
	assert_eq!(after.count, 2, "the two expired rows must be subtracted");
	assert_eq!(row_entry_count(&engine, &op, &base("us")), 2, "only the two fresh row entries remain");
}

#[test]
fn non_partitioned_eviction_forgets_state() {
	let engine = TestEngine::new();
	let mut op = build_op(false, Some(hour_ttl()));

	insert_at(&engine, &mut op, false, &[("", 1), ("", 2)], 1, T0);
	insert_at(&engine, &mut op, false, &[("", 3)], 3, AFTER);

	fire(&engine, &mut op, &[], AFTER);

	let global = metadata(&engine, &[]).expect("the global ring keeps a single metadata key");
	assert_eq!(global.count, 1, "only the fresh row remains counted");
	assert_eq!(row_entry_count(&engine, &op, &[]), 1, "only the fresh row entry remains");
	assert_eq!(forward_count(&engine, &op), 1);
}

#[test]
fn an_expired_row_behind_a_live_head_is_cut_at_its_own_due() {
	// an older row placed behind a younger head must still expire on time, or it leaks until the head ages out
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));

	insert_at(&engine, &mut op, true, &[("us", 1)], 1, AFTER);
	insert_at(&engine, &mut op, true, &[("us", 2)], 2, T0);

	assert_eq!(metadata(&engine, &base("us")).unwrap().count, 2, "precondition: both rows are live");

	let out = fire(&engine, &mut op, &base("us"), AFTER);

	assert!(out.is_some(), "the older row is due, so the fire must cut it");
	assert_eq!(metadata(&engine, &base("us")).unwrap().count, 1, "only the live head remains counted");
	assert_eq!(row_entry_count(&engine, &op, &base("us")), 1, "only the live head keeps its row entry");
}

fn build_capped(partitioned: bool, capacity: u64) -> SinkRingBufferViewOperator {
	let mut op = build_op(partitioned, Some(hour_ttl()));
	op.capacity = capacity;
	op
}

fn rows_of(partitioned: bool, per_partition: usize, first_n: i32) -> Vec<(&'static str, i32)> {
	let bases: &[&'static str] = if partitioned {
		&["us", "eu"]
	} else {
		&[""]
	};
	(0..per_partition as i32).flat_map(|i| bases.iter().map(move |base| (*base, first_n + i))).collect()
}

fn counted(engine: &TestEngine, op: &mut SinkRingBufferViewOperator, diff: Diff) -> StorageCounts {
	let mut txn = deferred_txn(engine);
	op.apply(
		&mut txn,
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![diff],
			DateTime::from_nanos(T0),
		),
	)
	.unwrap();
	let counts = txn.storage_counts;
	commit_flow_pending(engine, &mut txn);
	counts
}

fn eviction_counts(partitioned: bool, evicted: usize) -> StorageCounts {
	let engine = TestEngine::new();
	let mut op = build_capped(partitioned, 3);
	let stored = rows_of(partitioned, 3, 1);
	insert(&engine, &mut op, partitioned, &stored, 1);
	let incoming = rows_of(partitioned, evicted, 100);
	let first_rn = stored.len() as u64 + 1;
	counted(&engine, &mut op, Diff::insert(columns_at(partitioned, &incoming, first_rn, T0)))
}

#[test]
fn a_ring_view_write_makes_exactly_the_reads_it_has_always_made() {
	let counts = |get_many_calls, state_fetch_calls, ranges| StorageCounts {
		get_many_calls,
		state_fetch_calls,
		ranges,
	};
	let fresh = |partitioned: bool| {
		let engine = TestEngine::new();
		let mut op = build_capped(partitioned, 3);
		let rows = rows_of(partitioned, 1, 1);
		counted(&engine, &mut op, Diff::insert(columns_at(partitioned, &rows, 1, T0)))
	};
	assert_eq!(fresh(false), counts(1, 3, 0));
	assert_eq!(eviction_counts(false, 1), counts(0, 3, 1));
	assert_eq!(update_counts(false, 1), counts(1, 1, 0));
}

#[test]
fn a_capacity_eviction_reads_storage_as_often_for_three_evicted_rows_as_for_one() {
	for partitioned in [false, true] {
		let (more, fewer) = (eviction_counts(partitioned, 3), eviction_counts(partitioned, 1));
		assert!(
			reads_no_more(&more, &fewer),
			"evicting more rows must not add storage reads (partitioned: {partitioned}): {more:?} vs {fewer:?}"
		);
	}
}

fn reads_no_more(more: &StorageCounts, fewer: &StorageCounts) -> bool {
	more.get_many_calls <= fewer.get_many_calls
		&& more.state_fetch_calls <= fewer.state_fetch_calls
		&& more.ranges <= fewer.ranges
}

fn stored_three(partitioned: bool) -> (TestEngine, SinkRingBufferViewOperator, Vec<(&'static str, i32)>) {
	let engine = TestEngine::new();
	let mut op = build_op(partitioned, Some(hour_ttl()));
	let stored = rows_of(partitioned, 3, 1);
	insert(&engine, &mut op, partitioned, &stored, 1);
	(engine, op, stored)
}

fn remove_counts(partitioned: bool, removed: usize) -> StorageCounts {
	let (engine, mut op, stored) = stored_three(partitioned);
	let width = if partitioned {
		2
	} else {
		1
	};
	let pre = columns_at(partitioned, &stored[..removed * width], 1, T0);
	counted(&engine, &mut op, Diff::remove(pre))
}

#[test]
fn a_remove_reads_storage_as_often_for_three_rows_as_for_one() {
	for partitioned in [false, true] {
		let (more, fewer) = (remove_counts(partitioned, 3), remove_counts(partitioned, 1));
		assert!(
			reads_no_more(&more, &fewer),
			"removing more rows must not add storage reads (partitioned: {partitioned}): {more:?} vs {fewer:?}"
		);
	}
}

fn update_counts(partitioned: bool, updated: usize) -> StorageCounts {
	let (engine, mut op, stored) = stored_three(partitioned);
	let width = if partitioned {
		2
	} else {
		1
	};
	let pre_rows = &stored[..updated * width];
	let post_rows: Vec<(&str, i32)> = pre_rows.iter().map(|(base, n)| (*base, n + 1000)).collect();
	let pre = columns_at(partitioned, pre_rows, 1, T0);
	let post = columns_at(partitioned, &post_rows, 1, T0);
	counted(&engine, &mut op, Diff::update(pre, post))
}

#[test]
fn an_update_reads_storage_as_often_for_three_rows_as_for_one() {
	for partitioned in [false, true] {
		assert_eq!(
			update_counts(partitioned, 3),
			update_counts(partitioned, 1),
			"updating more rows must not add storage reads (partitioned: {partitioned})"
		);
	}
}

fn expiry_counts(partitioned: bool, expired: usize) -> StorageCounts {
	let engine = TestEngine::new();
	let mut op = build_op(partitioned, Some(hour_ttl()));
	insert_at(&engine, &mut op, partitioned, &rows_of(partitioned, expired, 1), 1, T0);
	let mut txn = deferred_txn(&engine);
	let partition = if partitioned {
		base("us")
	} else {
		Vec::new()
	};
	let key = op.row_ttl.as_ref().unwrap().timer_key(&partition_of_values(&partition));
	op.on_timer(
		&mut txn,
		Timer {
			due: DateTime::from_nanos(AFTER),
			kind: TimerKind::RowTtl,
			key,
		},
	)
	.unwrap()
	.expect("the due rows are evicted");
	txn.storage_counts
}

#[test]
fn a_ttl_eviction_reads_storage_as_often_for_three_due_rows_as_for_one() {
	for partitioned in [false, true] {
		assert_eq!(
			expiry_counts(partitioned, 3),
			expiry_counts(partitioned, 1),
			"expiring more rows must not add storage reads (partitioned: {partitioned})"
		);
	}
}

#[test]
fn an_apply_that_leaves_the_metadata_unchanged_writes_no_metadata() {
	let (engine, mut op, stored) = stored_three(false);
	let post_rows: Vec<(&str, i32)> = stored.iter().map(|(base, n)| (*base, n + 1000)).collect();
	let mut txn = deferred_txn(&engine);
	op.apply(
		&mut txn,
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![Diff::update(columns_at(false, &stored, 1, T0), columns_at(false, &post_rows, 1, T0))],
			DateTime::from_nanos(T0),
		),
	)
	.unwrap();

	assert!(
		txn.pending.write_at(&RingBufferMetadataKey::encoded(RB)).is_none(),
		"an update moves no ring slot, so the metadata row must not be rewritten"
	);
	assert!(
		txn.pending.write_at(&scoped_key(OperatorId(1), &op.meta_key(None))).is_none(),
		"the metadata mirror must not be rewritten either"
	);
	assert!(txn.emitted, "the update itself still reaches the view");
}

fn single_rows(rows: &[(i32, u64)]) -> Vec<Row> {
	let layout = input_layout(false);
	let at = DateTime::from_nanos(T0);
	let values = rows.iter().map(|(n, rn)| stamped_values(*n, *rn, at)).collect();
	row_values(&layout, values)
}

#[test]
fn a_remove_naming_a_row_twice_releases_it_once() {
	let (engine, mut op, _) = stored_three(false);
	counted(&engine, &mut op, Diff::remove(single_rows(&[(1, 1), (1, 1)])));

	assert_eq!(metadata(&engine, &[]).unwrap().count, 2, "the row is removed once");
	assert_eq!(forward_count(&engine, &op), 2);
}

#[test]
fn a_source_row_inserted_again_while_its_old_copy_is_evicted_keeps_its_new_forward() {
	let engine = TestEngine::new();
	let mut op = build_capped(false, 1);
	counted(&engine, &mut op, Diff::insert(single_rows(&[(10, 1)])));
	counted(&engine, &mut op, Diff::insert(single_rows(&[(20, 1)])));
	assert_eq!(forward_count(&engine, &op), 1, "the source row keeps one forward");

	counted(&engine, &mut op, Diff::remove(single_rows(&[(20, 1)])));

	assert_eq!(metadata(&engine, &[]).unwrap().count, 0, "the remove finds the new copy");
	assert_eq!(row_entry_count(&engine, &op, &[]), 0);
}

fn one_change(engine: &TestEngine, op: &mut SinkRingBufferViewOperator, diffs: Vec<Diff>) {
	let mut txn = deferred_txn(engine);
	op.apply(
		&mut txn,
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			diffs,
			DateTime::from_nanos(T0),
		),
	)
	.unwrap();
	commit_flow_pending(engine, &mut txn);
}

#[test]
fn a_row_inserted_and_removed_in_one_change_is_gone() {
	let engine = TestEngine::new();
	let mut op = build_capped(false, 3);
	one_change(
		&engine,
		&mut op,
		vec![Diff::insert(single_rows(&[(10, 1)])), Diff::remove(single_rows(&[(10, 1)]))],
	);

	assert_eq!(metadata(&engine, &[]).map_or(0, |metadata| metadata.count), 0, "the row must not survive");
	assert_eq!(forward_count(&engine, &op), 0);
}

#[test]
fn a_row_inserted_and_updated_in_one_change_is_stored_once() {
	let engine = TestEngine::new();
	let mut op = build_capped(false, 3);
	one_change(
		&engine,
		&mut op,
		vec![
			Diff::insert(single_rows(&[(10, 1)])),
			Diff::update(single_rows(&[(10, 1)]), single_rows(&[(11, 1)])),
		],
	);

	assert_eq!(metadata(&engine, &[]).unwrap().count, 1, "one source row, one stored row");
	assert_eq!(forward_count(&engine, &op), 1);
}

#[test]
fn an_insert_before_a_remove_in_one_change_evicts_before_the_remove_makes_room() {
	let engine = TestEngine::new();
	let mut op = build_capped(false, 2);
	counted(&engine, &mut op, Diff::insert(single_rows(&[(10, 1), (20, 2)])));
	one_change(
		&engine,
		&mut op,
		vec![Diff::insert(single_rows(&[(30, 3)])), Diff::remove(single_rows(&[(20, 2)]))],
	);

	assert_eq!(metadata(&engine, &[]).unwrap().count, 1, "row 3 evicts row 1, then row 2 is removed");
	assert_eq!(forward_count(&engine, &op), 1);
}

fn build_capped_op(capacity: u64) -> SinkRingBufferViewOperator {
	let View::RingBuffer(mut def) = view_def(false) else {
		unreachable!()
	};
	def.capacity = capacity;
	let resolved = ResolvedView::new(
		Fragment::internal("rb"),
		ResolvedNamespace::new(Fragment::internal("test"), Namespace::system()),
		View::RingBuffer(def),
	);
	SinkRingBufferViewOperator::new(
		OperatorId(1),
		resolved,
		capacity,
		Vec::new(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(input_layout(false)))
}

fn row_writes(txn: &DeferredTransaction) -> Vec<(TaggedKey, PendingWrite)> {
	txn.pending
		.rows_ordered()
		.filter_map(|(key, write)| match TaggedKey::decode(key) {
			Some(
				key @ TaggedKey::Row(RowKey {
					storage: RB,
					..
				}),
			) => Some((key, write.clone())),
			_ => None,
		})
		.collect()
}

fn push_out(capacity: u64, stored: &[(&'static str, i32)]) -> DeferredTransaction {
	let engine = TestEngine::new();
	let mut op = build_capped_op(capacity);
	insert(&engine, &mut op, false, stored, 1);

	let mut txn = deferred_txn(&engine);
	txn.capture_emits();
	op.apply(
		&mut txn,
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			vec![Diff::insert(columns_at(false, &[("", 9)], stored.len() as u64 + 1, T0))],
			DateTime::from_nanos(T0),
		),
	)
	.unwrap();
	txn
}

#[test]
fn a_capacity_push_out_removes_the_oldest_row_and_sets_a_fresh_key() {
	let txn = push_out(1, &[("", 1)]);
	let writes = row_writes(&txn);
	assert_eq!(writes.len(), 2, "a push-out removes the victim and sets the new row: {writes:?}");
	assert_eq!(
		writes[0].0,
		TaggedKey::Row(RowKey {
			storage: RB,
			row: RowNumber(1),
		}),
		"the victim is removed under its own key"
	);
	assert!(
		matches!(
			writes[0].1,
			PendingWrite::Remove {
				announce: RemoveVisibility::Announced
			}
		),
		"the victim's remove is announced: {writes:?}"
	);
	assert_eq!(
		writes[1].0,
		TaggedKey::Row(RowKey {
			storage: RB,
			row: RowNumber(2),
		}),
		"the new row gets a fresh row number"
	);
	assert!(matches!(writes[1].1, PendingWrite::Set(_)), "the new row is a set: {writes:?}");
}

#[test]
fn a_capacity_push_out_announces_a_remove_of_the_oldest_row_and_an_insert() {
	let mut txn = push_out(3, &[("", 1), ("", 2), ("", 3)]);
	let emitted = txn.take_emits(ViewId(1));
	assert_eq!(emitted.len(), 2, "a remove then an insert per push-out: {emitted:?}");
	let Diff::Remove {
		pre,
		..
	} = &emitted[0]
	else {
		panic!("a push-out must announce the remove first, got {emitted:?}");
	};
	assert_eq!(cell(pre, "n"), Value::Int32(1), "the removed row is the oldest row");
	let Diff::Insert {
		post,
		..
	} = &emitted[1]
	else {
		panic!("a push-out must announce the insert second, got {emitted:?}");
	};
	assert_eq!(cell(post, "n"), Value::Int32(9));
}

fn cell(rows: &[Row], name: &str) -> Value {
	values_of(&view_layout(&view_def(false)).unwrap(), rows, name).remove(0)
}

#[test]
fn a_late_remove_of_an_evicted_source_row_leaves_the_new_row() {
	let engine = TestEngine::new();
	let mut op = build_capped_op(1);
	counted(&engine, &mut op, Diff::insert(single_rows(&[(10, 1)])));
	counted(&engine, &mut op, Diff::insert(single_rows(&[(20, 2)])));

	counted(&engine, &mut op, Diff::remove(single_rows(&[(10, 1)])));

	assert_eq!(metadata(&engine, &[]).unwrap().count, 1, "the new occupant survives");
	assert_eq!(forward_count(&engine, &op), 1, "only the occupant's forward remains");
	let mut txn = deferred_txn(&engine);
	let stored = txn.get(&[RowKey::encoded(RB, RowNumber(2))]).unwrap().pop().flatten();
	assert!(stored.is_some(), "the new row is still stored");
}

fn row_removes_of_a_ttl_expiry(ttl_eviction: EvictionVisibility) -> Vec<PendingWrite> {
	let engine = TestEngine::new();
	let mut op = build_op_with(false, Some(hour_ttl()), ttl_eviction);
	insert_at(&engine, &mut op, false, &[("us", 1), ("us", 2)], 1, T0);

	let mut txn = deferred_txn(&engine);
	let key = op.row_ttl.as_ref().unwrap().timer_key(&None);
	op.on_timer(
		&mut txn,
		Timer {
			due: DateTime::from_nanos(AFTER),
			kind: TimerKind::RowTtl,
			key,
		},
	)
	.unwrap();
	txn.pending
		.rows_ordered()
		.filter(|(key, write)| {
			matches!(
				TaggedKey::decode(key),
				Some(TaggedKey::Row(RowKey {
					storage: RB,
					..
				}))
			) && matches!(write, PendingWrite::Remove { .. })
		})
		.map(|(_, write)| write.clone())
		.collect()
}

#[test]
fn a_visible_ttl_expiry_is_announced() {
	let removes = row_removes_of_a_ttl_expiry(EvictionVisibility::Visible);
	assert_eq!(removes.len(), 2, "both expired rows must be removed: {removes:?}");
	assert!(
		removes.iter().all(|write| matches!(
			write,
			PendingWrite::Remove {
				announce: RemoveVisibility::Announced
			}
		)),
		"a visible ttl expiry must announce every remove: {removes:?}"
	);
}

#[test]
fn a_silent_ttl_expiry_stays_unobserved() {
	let removes = row_removes_of_a_ttl_expiry(EvictionVisibility::Silent);
	assert_eq!(removes.len(), 2, "both expired rows must be removed: {removes:?}");
	assert!(
		removes.iter().all(|write| matches!(
			write,
			PendingWrite::Remove {
				announce: RemoveVisibility::Unobserved
			}
		)),
		"a silent ttl expiry must keep every remove unobserved: {removes:?}"
	);
}

fn registered(engine: &TestEngine, values: &[Value]) -> bool {
	let mut txn = deferred_txn(engine);
	let partition = partition_of_values(values).expect("a partitioned view hashes its values");
	txn.get(&[PartitionKey::encoded(ObjectId::from(RB), partition)]).unwrap().pop().flatten().is_some()
}

#[test]
fn an_expired_partition_loses_its_registry_row_and_a_new_row_registers_it_again() {
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));
	insert_at(&engine, &mut op, true, &[("us", 1), ("us", 2)], 1, T0);
	insert_at(&engine, &mut op, true, &[("eu", 3), ("eu", 4)], 3, AFTER);
	assert!(registered(&engine, &base("us")), "a written partition must be registered");

	fire(&engine, &mut op, &base("us"), AFTER);

	assert!(!registered(&engine, &base("us")), "the fully expired partition must lose its registry row");
	assert!(registered(&engine, &base("eu")), "the live partition must keep its registry row");

	insert_at(&engine, &mut op, true, &[("us", 5)], 5, AFTER);
	assert!(registered(&engine, &base("us")), "a new row must register the partition again");
}

#[test]
fn a_partially_expired_partition_keeps_its_registry_row() {
	let engine = TestEngine::new();
	let mut op = build_op(true, Some(hour_ttl()));
	insert_at(&engine, &mut op, true, &[("us", 1)], 1, T0);
	insert_at(&engine, &mut op, true, &[("us", 2)], 2, AFTER);

	fire(&engine, &mut op, &base("us"), AFTER);

	assert_eq!(metadata(&engine, &base("us")).unwrap().count, 1, "one row must survive");
	assert!(registered(&engine, &base("us")), "a partition that still holds a row must stay registered");
}

fn row_ttl_entries(engine: &TestEngine, op: &SinkRingBufferViewOperator) -> usize {
	deferred_txn(engine)
		.operator_queue_peek(
			op.operator,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			Bound::Unbounded,
			usize::MAX,
		)
		.len()
}

#[test]
fn a_capacity_overwrite_clears_the_overwritten_rows_due_entry() {
	// an overwritten slot that keeps its due entry would leak ttl state for every row ever pushed out
	let engine = TestEngine::new();
	let mut op = build_capped(false, 2);
	insert_at(&engine, &mut op, false, &[("", 1), ("", 2)], 1, T0);
	insert_at(&engine, &mut op, false, &[("", 3)], 3, AFTER);

	assert_eq!(metadata(&engine, &[]).unwrap().count, 2, "precondition: the ring stays full");

	assert!(fire(&engine, &mut op, &[], AFTER).is_some(), "the surviving T0 row is cut at its due time");
	assert_eq!(metadata(&engine, &[]).unwrap().count, 1, "the row written at AFTER is still live");
	assert_eq!(row_ttl_entries(&engine, &op), 1, "the overwritten row's stale entry is dropped by the fire");
}

#[test]
fn a_ttl_cut_releases_the_ring_so_the_next_insert_evicts_no_live_row() {
	// a cut that forgets to release keeps the count full, and the next insert pushes out a live row
	let engine = TestEngine::new();
	let mut op = build_capped(false, 2);
	insert_at(&engine, &mut op, false, &[("", 1)], 1, T0);
	insert_at(&engine, &mut op, false, &[("", 2)], 2, AFTER);

	assert!(fire(&engine, &mut op, &[], AFTER).is_some(), "precondition: the old row is cut");
	assert_eq!(metadata(&engine, &[]).unwrap().count, 1);

	insert_at(&engine, &mut op, false, &[("", 3)], 3, AFTER);

	assert_eq!(metadata(&engine, &[]).unwrap().count, 2, "the cut made room, so the ring holds both live rows");
	assert_eq!(forward_count(&engine, &op), 2, "the live row inserted at AFTER must survive the next insert");
	assert_eq!(row_ttl_entries(&engine, &op), 2);
}

#[test]
fn an_update_that_moves_a_rows_time_later_moves_its_due_time() {
	// a due time left at the pre-update time would cut a row that is still young
	let engine = TestEngine::new();
	let mut op = build_op(false, Some(hour_ttl()));
	insert_at(&engine, &mut op, false, &[("", 1)], 1, T0);
	one_change(
		&engine,
		&mut op,
		vec![Diff::update(columns_at(false, &[("", 1)], 1, T0), columns_at(false, &[("", 2)], 1, AFTER))],
	);

	assert!(fire(&engine, &mut op, &[], AFTER).is_none(), "the row is an hour younger than its first due time");
	assert_eq!(metadata(&engine, &[]).unwrap().count, 1);

	assert!(fire(&engine, &mut op, &[], AFTER + HOUR).is_some(), "the row is cut at its moved due time");
	assert_eq!(row_ttl_entries(&engine, &op), 0);
}

#[test]
fn a_remove_before_the_due_time_clears_the_rows_due_entry() {
	// a removed row that keeps its due entry would be cut again later against a slot that holds nothing
	let engine = TestEngine::new();
	let mut op = build_op(false, Some(hour_ttl()));
	insert_at(&engine, &mut op, false, &[("", 1), ("", 2)], 1, T0);
	one_change(&engine, &mut op, vec![Diff::remove(columns_at(false, &[("", 1)], 1, T0))]);

	assert!(fire(&engine, &mut op, &[], AFTER).is_some(), "the surviving row is cut at its due time");
	assert!(metadata(&engine, &[]).is_none_or(|metadata| metadata.count == 0), "no row is left");
	assert_eq!(row_ttl_entries(&engine, &op), 0, "the removed row's stale entry is dropped by the fire");
}

#[test]
fn a_row_inserted_and_removed_in_one_change_is_never_cut() {
	// the row's entry outlives it, so a fire that trusts the entry would cut a slot that holds nothing
	let engine = TestEngine::new();
	let mut op = build_op(false, Some(hour_ttl()));
	one_change(
		&engine,
		&mut op,
		vec![
			Diff::insert(columns_at(false, &[("", 1)], 1, T0)),
			Diff::remove(columns_at(false, &[("", 1)], 1, T0)),
		],
	);

	assert!(fire(&engine, &mut op, &[], AFTER).is_none(), "a row gone by the end of the change must never be cut");
	assert_eq!(row_ttl_entries(&engine, &op), 0, "the fire must drop the removed row's entry");
}

fn captured(
	engine: &TestEngine,
	op: &mut SinkRingBufferViewOperator,
	diffs: Vec<Diff>,
) -> Vec<(&'static str, Vec<Value>)> {
	let mut txn = deferred_txn(engine);
	txn.capture_emits();
	op.apply(
		&mut txn,
		Change::from_flow(
			OperatorId(1),
			ChangeVersion::from(CommitVersion(1)),
			diffs,
			DateTime::from_nanos(T0),
		),
	)
	.unwrap();
	let layout = view_layout(&view_def(false)).unwrap();
	let emitted = txn
		.take_emits(ViewId(1))
		.into_iter()
		.flat_map(|diff| match diff {
			Diff::Insert {
				post,
				..
			} => vec![("insert", values_of(&layout, &post, SystemColumn::RowNumbers.name()))],
			Diff::Remove {
				pre,
				..
			} => vec![("remove", values_of(&layout, &pre, SystemColumn::RowNumbers.name()))],
			Diff::Update {
				pre,
				post,
				..
			} => vec![
				("update pre", values_of(&layout, &pre, SystemColumn::RowNumbers.name())),
				("update post", values_of(&layout, &post, SystemColumn::RowNumbers.name())),
			],
		})
		.collect();
	commit_flow_pending(engine, &mut txn);
	emitted
}

#[test]
fn every_emit_names_the_ring_storage_row_the_view_cdc_carries() {
	// a fused child keys rows by the emitted row number, so an emit under the source row number never matches its
	// cdc
	let engine = TestEngine::new();
	let mut op = build_capped_op(3);
	insert(&engine, &mut op, false, &[("", 1), ("", 2), ("", 3)], 1000);
	let rows = |rows: &[u64]| rows.iter().map(|&row| Value::Uint64(row)).collect::<Vec<_>>();

	let pushed = captured(&engine, &mut op, vec![Diff::insert(columns_at(false, &[("", 9)], 2000, T0))]);
	assert_eq!(pushed, vec![("remove", rows(&[1])), ("insert", rows(&[4]))], "a push-out names storage rows");

	let updated = captured(
		&engine,
		&mut op,
		vec![Diff::update(columns_at(false, &[("", 2)], 1001, T0), columns_at(false, &[("", 20)], 1001, T0))],
	);
	assert_eq!(
		updated,
		vec![("update pre", rows(&[2])), ("update post", rows(&[2]))],
		"an update names its storage row"
	);

	let removed = captured(&engine, &mut op, vec![Diff::remove(columns_at(false, &[("", 3)], 1002, T0))]);
	assert_eq!(removed, vec![("remove", rows(&[3]))], "a remove names its storage row");

	let fresh = captured(&engine, &mut op, vec![Diff::insert(columns_at(false, &[("", 7)], 3000, T0))]);
	assert_eq!(fresh, vec![("insert", rows(&[5]))], "a fresh insert names its storage row");
}

fn sym_ring(dictionary: &Dictionary) -> (View, SinkRingBufferViewOperator) {
	let n = CatalogColumn {
		id: ColumnId(1),
		name: "n".to_string(),
		constraint: TypeConstraint::of(ValueType::Int32),
		properties: vec![],
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	};
	let view = View::RingBuffer(RingBufferView {
		id: ViewId(1),
		namespace: NamespaceId(1),
		name: "rb".to_string(),
		kind: ViewKind::Deferred,
		columns: vec![n, emit_sym_column(2, 1, dictionary)],
		primary_key: None,
		partition_by: Vec::new(),
		capacity: 2,
		sort: vec![],
	});
	let resolved = ResolvedView::new(
		Fragment::internal("rb"),
		ResolvedNamespace::new(Fragment::internal("test"), Namespace::system()),
		view.clone(),
	);
	let op = SinkRingBufferViewOperator::new(
		OperatorId(1),
		resolved,
		2,
		Vec::new(),
		RuntimeContext::builder(Spawner::inline()).clock(Clock::Mock(MockClock::from_millis(0))).build(),
	)
	.with_input_layout(Some(sym_layout()));
	(view, op)
}

fn sym_layout() -> RowLayout {
	layout_of(&[
		("n", TypeSpec::bare(ValueType::Int32)),
		("sym", TypeSpec::bare(ValueType::Utf8)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	])
}

fn sym_rows(rows: &[(u64, &str)], time: i64) -> Vec<Row> {
	let at = Value::DateTime(DateTime::from_nanos(time));
	row_values(
		&sym_layout(),
		rows.iter()
			.map(|&(rn, sym)| {
				vec![
					("n", Value::Int32(rn as i32)),
					("sym", Value::Utf8(sym.to_string())),
					(SystemColumn::RowNumbers.name(), Value::Uint64(rn)),
					(SystemColumn::CreatedAt.name(), at.clone()),
					(SystemColumn::UpdatedAt.name(), at.clone()),
					(SystemColumn::Time.name(), at.clone()),
				]
			})
			.collect(),
	)
}

fn sym_change(diff: Diff) -> Change {
	Change::from_flow(OperatorId(1), ChangeVersion::from(CommitVersion(1)), vec![diff], DateTime::from_nanos(T0))
}

#[test]
fn a_capturing_ringbuffer_view_gets_the_emitted_rows_of_every_diff_kind_and_of_its_evictions() {
	// A fused reader must get exactly the rows a ring buffer captured before the emit build became lazy.
	let engine = TestEngine::new();
	let dictionary = emit_syms(&engine);
	let (view, mut op) = sym_ring(&dictionary);
	let mut txn = engine.flow_txn().catalog(engine.catalog()).clock_millis(0).deferred();
	txn.capture_emits();
	for diff in [
		Diff::insert(sym_rows(&[(1, "sol"), (2, "eth")], T0)),
		Diff::insert(sym_rows(&[(3, "btc")], T0 + 1)),
		Diff::update(sym_rows(&[(3, "btc")], T0 + 1), sym_rows(&[(3, "usdc")], T0 + 2)),
		Diff::remove(sym_rows(&[(3, "usdc")], T0 + 2)),
	] {
		op.apply(&mut txn, sym_change(diff)).unwrap();
	}
	let emitted = txn.take_emits(ViewId(1));
	assert_eq!(
		rendered_emits(&view, &emitted),
		vec![
			"insert n=1 sym=1 #rownum=1 #created_at=1970-01-01T00:16:40.000000000Z #updated_at=1970-01-01T00:16:40.000000000Z #time=1970-01-01T00:16:40.000000000Z #commit_version=none #sequence=none",
			"insert n=2 sym=2 #rownum=2 #created_at=1970-01-01T00:16:40.000000000Z #updated_at=1970-01-01T00:16:40.000000000Z #time=1970-01-01T00:16:40.000000000Z #commit_version=none #sequence=none",
			"remove n=1 sym=1 #rownum=1 #created_at=1970-01-01T00:16:40.000000000Z #updated_at=1970-01-01T00:16:40.000000000Z #time=1970-01-01T00:16:40.000000000Z #commit_version=none #sequence=1",
			"insert n=3 sym=3 #rownum=3 #created_at=1970-01-01T00:16:40.000000001Z #updated_at=1970-01-01T00:16:40.000000001Z #time=1970-01-01T00:16:40.000000001Z #commit_version=none #sequence=none",
			"update pre n=3 sym=3 #rownum=3 #created_at=1970-01-01T00:16:40.000000001Z #updated_at=1970-01-01T00:16:40.000000001Z #time=1970-01-01T00:16:40.000000001Z #commit_version=none #sequence=none",
			"update post n=3 sym=4 #rownum=3 #created_at=1970-01-01T00:16:40.000000002Z #updated_at=1970-01-01T00:16:40.000000002Z #time=1970-01-01T00:16:40.000000002Z #commit_version=none #sequence=none",
			"remove n=3 sym=4 #rownum=3 #created_at=1970-01-01T00:16:40.000000002Z #updated_at=1970-01-01T00:16:40.000000002Z #time=1970-01-01T00:16:40.000000002Z #commit_version=none #sequence=none",
		]
	);
}

#[test]
fn a_non_capturing_ringbuffer_view_update_builds_no_emitted_rows() {
	// The pre row dictionary lookup only feeds the emitted rows, so it must run exactly when a reader captures
	// them.
	let engine = TestEngine::new();
	let dictionary = emit_syms(&engine);
	let (_, mut op) = sym_ring(&dictionary);
	let mut txn = engine.flow_txn().catalog(engine.catalog()).clock_millis(0).deferred();
	op.apply(&mut txn, sym_change(Diff::insert(sym_rows(&[(1, "sol")], T0)))).unwrap();
	let never_interned =
		|| sym_change(Diff::update(sym_rows(&[(1, "ghost")], T0), sym_rows(&[(1, "usdc")], T0 + 1)));

	op.apply(&mut txn, never_interned())
		.expect("a non-capturing update must not look up its pre rows in the dictionary");
	assert!(txn.emitted, "a non-capturing update must still mark the transaction emitted");

	txn.capture_emits();
	let err = op
		.apply(&mut txn, never_interned())
		.expect_err("a capturing update must look up its pre rows in the dictionary");
	assert_eq!(err.code, "FLOW_088", "expected FLOW_088, got {:?}: {}", err.code, err.message);
}
