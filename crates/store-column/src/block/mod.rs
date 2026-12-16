// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use reifydb_codec::row::layout::RowLayout;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::value_type::{ValueType, field::FieldType},
};
use serde::{Deserialize, Serialize};
use vortex_array::ArrayRef;

pub const CHUNK_ROWS: usize = 8_192;

#[derive(Clone)]
pub struct ColumnChunks {
	pub ty: ValueType,
	pub nullable: bool,
	pub field_type: FieldType,
	pub chunks: Vec<ArrayRef>,
}

impl ColumnChunks {
	pub fn new(ty: ValueType, nullable: bool, field_type: FieldType, chunks: Vec<ArrayRef>) -> Self {
		Self {
			ty,
			nullable,
			field_type,
			chunks,
		}
	}

	pub fn len(&self) -> usize {
		self.chunks.iter().map(|c| c.len()).sum()
	}

	pub fn is_empty(&self) -> bool {
		self.chunks.iter().all(|c| c.is_empty())
	}

	pub fn iter_range_chunks(&self, start: usize, end: usize) -> Vec<(usize, usize, usize)> {
		reifydb_assertions! {
			assert!(start <= end, "iter_range_chunks: start {start} > end {end}");
		}
		let mut out = Vec::new();
		if start == end {
			return out;
		}
		let mut chunk_offset = 0usize;
		for (idx, chunk) in self.chunks.iter().enumerate() {
			let chunk_len = chunk.len();
			let chunk_end = chunk_offset + chunk_len;
			if chunk_offset >= end {
				break;
			}
			if chunk_end > start && chunk_len > 0 {
				let intra_start = start.saturating_sub(chunk_offset);
				let intra_end = (end - chunk_offset).min(chunk_len);
				out.push((idx, intra_start, intra_end));
			}
			chunk_offset = chunk_end;
		}
		out
	}
}

pub fn chunk_ranges(rows: usize) -> Vec<Range<usize>> {
	(0..rows.max(1)).step_by(CHUNK_ROWS).map(|start| start..(start + CHUNK_ROWS).min(rows)).collect()
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BlockEncodingHeader {
	pub name: String,
	pub version: u32,
	pub config: Vec<u8>,
	pub user: Vec<BlockUserColumn>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BlockUserColumn {
	pub name: String,
	pub ty: ValueType,
	pub nullable: bool,
	pub field_type: FieldType,
}

pub type Schema = Arc<Vec<(String, ValueType, bool)>>;

#[derive(Clone)]
pub struct BlockData {
	pub schema: Schema,
	pub columns: Vec<ColumnChunks>,
	pub block_encoding: Option<BlockEncodingHeader>,
}

impl BlockData {
	pub fn new(schema: Schema, columns: Vec<ColumnChunks>) -> Self {
		reifydb_assertions! {
			assert_eq!(schema.len(), columns.len(), "BlockData::new: schema and columns length mismatch");
		}
		Self {
			schema,
			columns,
			block_encoding: None,
		}
	}

	pub fn with_block_encoding(mut self, block_encoding: Option<BlockEncodingHeader>) -> Self {
		self.block_encoding = block_encoding;
		self
	}

	pub fn len(&self) -> usize {
		self.columns.first().map(|c| c.len()).unwrap_or(0)
	}

	pub fn is_empty(&self) -> bool {
		self.columns.first().map(|c| c.is_empty()).unwrap_or(true)
	}

	pub fn layout(&self) -> Result<RowLayout, ValueError> {
		RowLayout::overlay(
			self.schema
				.iter()
				.zip(&self.columns)
				.map(|((name, _, _), column)| (name.clone(), column.field_type.clone())),
		)
	}

	pub fn column_by_name(&self, name: &str) -> Option<(usize, &ColumnChunks)> {
		self.schema.iter().position(|(n, _, _)| n == name).map(|i| (i, &self.columns[i]))
	}
}

#[cfg(test)]
mod tests;
