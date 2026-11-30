// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::value_type::{ValueType, field::FieldType},
};
use serde::{Deserialize, Serialize};
use vortex_array::ArrayRef;

use crate::error::vortex;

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

	pub fn single(ty: ValueType, nullable: bool, field_type: FieldType, array: ArrayRef) -> Self {
		Self {
			ty,
			nullable,
			field_type,
			chunks: vec![array],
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

	pub fn column_by_name(&self, name: &str) -> Option<(usize, &ColumnChunks)> {
		self.schema.iter().position(|(n, _, _)| n == name).map(|i| (i, &self.columns[i]))
	}

	pub fn view_range(&self, start: usize, end: usize) -> Result<BlockData, ValueError> {
		reifydb_assertions! {
			assert!(start <= end, "view_range: start {start} > end {end}");
		}
		let mut sliced_columns = Vec::with_capacity(self.columns.len());
		for column in &self.columns {
			let ranges = column.iter_range_chunks(start, end);
			let mut sliced_chunks = Vec::with_capacity(ranges.len());
			for (idx, s, e) in ranges {
				sliced_chunks.push(column.chunks[idx].slice(s..e).map_err(vortex("view_range"))?);
			}
			sliced_columns.push(ColumnChunks::new(
				column.ty.clone(),
				column.nullable,
				column.field_type.clone(),
				sliced_chunks,
			));
		}
		Ok(BlockData::new(Arc::clone(&self.schema), sliced_columns)
			.with_block_encoding(self.block_encoding.clone()))
	}
}

#[cfg(test)]
mod tests;
