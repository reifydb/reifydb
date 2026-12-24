// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_model::{
	delta::RemoveVisibility,
	interface::catalog::{id::object::ViewId, storage::StorageId},
	key::row::RowKey,
};
use reifydb_value::{util::cowvec::CowVec, value::row_number::RowNumber};

use super::*;

#[test]
fn a_reverse_merge_interleaves_pending_and_stored_rows_and_hides_a_pending_remove() {
	let storage = StorageId::from(ViewId(1));
	let key = |row: u64| RowKey::encoded(storage, RowNumber(row));
	let bytes = |value: u8| EncodedBytes(CowVec::new(vec![value]));
	let tagged = |row: u64| TaggedKey::decode(&key(row)).unwrap();
	let stored: Vec<Result<MultiVersionRow<TaggedKey>, ValueError>> = [(1, 10), (2, 20), (4, 40)]
		.into_iter()
		.map(|(row, value)| {
			Ok(MultiVersionRow {
				key: tagged(row),
				bytes: bytes(value),
				version: CommitVersion(1),
			})
		})
		.collect();
	let pending = vec![
		(key(2), PendingWrite::Set(bytes(21))),
		(key(3), PendingWrite::Set(bytes(30))),
		(
			key(4),
			PendingWrite::Remove {
				announce: RemoveVisibility::Announced,
			},
		),
	];
	let merged: Vec<(TaggedKey, EncodedBytes)> =
		flow_merge_pending_iterator(pending, stored.into_iter(), CommitVersion(2), true)
			.map(|found| found.map(|row| (row.key, row.bytes)).unwrap())
			.collect();
	let expected: Vec<(TaggedKey, EncodedBytes)> =
		[(1, 10), (2, 21), (3, 30)].into_iter().map(|(row, value)| (tagged(row), bytes(value))).collect();
	assert_eq!(merged, expected, "a pending set replaces its stored row and a pending remove hides it");
}
