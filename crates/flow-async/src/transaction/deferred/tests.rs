// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::view::Row;
use reifydb_core::{
	interface::catalog::{id::buffer::QueueId, storage::StorageId},
	key::row::{RowKey, RowKeyRange},
};
use reifydb_flow::txn::{Emit, FlowBatch, FlowGet, Range};
use reifydb_testing::{
	engine::TestEngine,
	flow::rows::{layout_of, rows_of},
};
use reifydb_value::{
	util::cowvec::CowVec,
	value::{
		Value,
		row_number::RowNumber,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::*;
use crate::transaction::tests::FlowTxn;

#[test]
fn a_forward_range_sees_pending_rows_in_key_order() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let storage = StorageId::from(ViewId(1));
	let row = |row: u64| EncodedBytes(CowVec::new(vec![row as u8]));
	FlowBatch::set(
		&mut txn,
		vec![RowKey::encoded(storage, RowNumber(2)), RowKey::encoded(storage, RowNumber(1))],
		vec![row(2), row(1)],
	)
	.unwrap();
	let rows: Vec<EncodedBytes> = Range::range(&mut txn, RowKeyRange::storage_scan(storage), 16)
		.unwrap()
		.map(|found| found.unwrap().bytes)
		.collect();
	assert_eq!(rows, vec![row(2), row(1)], "row keys encode the row number descending");
}

#[test]
fn a_reverse_range_sees_pending_rows_oldest_first() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let storage = StorageId::from(ViewId(1));
	let row = |row: u64| EncodedBytes(CowVec::new(vec![row as u8]));
	FlowBatch::set(
		&mut txn,
		vec![RowKey::encoded(storage, RowNumber(2)), RowKey::encoded(storage, RowNumber(1))],
		vec![row(2), row(1)],
	)
	.unwrap();
	let rows: Vec<EncodedBytes> = Range::range_rev(&mut txn, RowKeyRange::storage_scan(storage), 16)
		.unwrap()
		.map(|found| found.unwrap().bytes)
		.collect();
	assert_eq!(rows, vec![row(1), row(2)], "a reverse range walks the row numbers upward");
}

#[test]
fn emit_marks_the_transaction_only_for_a_diff_with_rows() {
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();

	txn.emit(ViewId(1), 0, |_| Ok(Diff::insert(Vec::<Row>::new()))).unwrap();
	assert!(!txn.emitted, "an empty diff must not mark the transaction emitted");

	let layout = layout_of(&[("c", TypeSpec::bare(ValueType::Int32))]);
	txn.emit(ViewId(1), 1, |_| Ok(Diff::insert(rows_of(&layout, vec![vec![("c", Value::Int32(1))]])))).unwrap();
	assert!(txn.emitted, "a diff with a row must mark the transaction emitted");
}

#[test]
fn only_view_rows_read_from_storage_are_remembered() {
	// Queue items also change outside the flow, so a remembered one could be stale at commit.
	let engine = TestEngine::new();
	let mut txn = engine.flow_txn().clock_millis(0).deferred();
	let view_row = RowKey::encoded(StorageId::from(ViewId(1)), RowNumber(1));
	let queue_row = RowKey::encoded(StorageId::Queue(QueueId(1)), RowNumber(1));
	let written = RowKey::encoded(StorageId::from(ViewId(1)), RowNumber(2));
	FlowBatch::set(&mut txn, vec![written.clone()], vec![EncodedBytes(CowVec::new(vec![2]))]).unwrap();

	txn.get(&[view_row.clone(), queue_row.clone(), written.clone()]).unwrap();

	assert_eq!(txn.pending.stored_at(&view_row), Some(None), "the view row was read and is missing");
	assert_eq!(txn.pending.stored_at(&queue_row), None, "a queue row must be read again at commit");
	assert_eq!(txn.pending.stored_at(&written), None, "a pending write is not the stored row");
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StorageCounts {
	pub get_many_calls: usize,
	pub state_fetch_calls: usize,
	pub ranges: usize,
}
