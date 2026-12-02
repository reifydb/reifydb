// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::{
	column_block::{ColumnBlock, ColumnBlockSource},
	id::{buffer::SeriesId, column::ColumnBlockId, object::NamespaceId},
};
use reifydb_store_column::{device::BlockFileKey, store::ColumnStore};

use super::BlockSequenceReader;
use crate::vm::volcano::scan::column_decode::tests::encoded_block;

#[test]
fn encoded_block_without_decoder_fails() {
	let block = ColumnBlock {
		id: ColumnBlockId(42),
		namespace: NamespaceId(1),
		source: ColumnBlockSource::Series {
			series_id: SeriesId(9),
			partition: None,
			start: 0,
			end: 100,
		},
		row_count: 2,
		partition_values: Vec::new(),
		stats: Vec::new(),
	};
	let store = ColumnStore::memory().unwrap();
	store.write(&BlockFileKey::of(&block), &encoded_block(vec![1, 2], vec![5, 6], 1)).unwrap();
	let mut reader = BlockSequenceReader::new(Arc::new(store), vec![block], 1024);
	let Err(err) = reader.next() else {
		panic!("an encoded block read without a decoder must fail");
	};
	assert_eq!(err.0.code, "BENC_009");
	assert!(err.0.message.contains("42"), "the error must name the block: {}", err.0.message);
}
