// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use reifydb_core::{
	interface::catalog::storage::StorageId,
	key::row::{RowKey, RowKeyRange},
	value::batch::empty_batch,
};
use reifydb_flow::txn::{Emit, FlowBatch, Range};
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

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

	txn.emit(ViewId(1), Diff::insert(empty_batch())).unwrap();
	assert!(!txn.emitted, "an empty diff must not mark the transaction emitted");

	let column: ArrayRef = Arc::new(Int32Array::from(vec![1]));
	txn.emit(ViewId(1), Diff::insert(RecordBatch::try_from_iter([("c", column)]).unwrap())).unwrap();
	assert!(txn.emitted, "a diff with a row must mark the transaction emitted");
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct StorageCounts {
	pub get_many_calls: usize,
	pub state_fetch_calls: usize,
	pub ranges: usize,
}
