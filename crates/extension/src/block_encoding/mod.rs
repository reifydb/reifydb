// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
pub mod registry;

use std::ops::Range;

use reifydb_codec::row::layout::names::NameLookup;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::field::FieldType},
};
use vortex_array::ArrayRef;

use crate::block_encoding::error::BlockEncodingError;

#[derive(Clone, Debug, PartialEq)]
pub struct BlockField {
	pub name: String,
	pub field_type: FieldType,
	pub nullable: bool,
}

pub trait BlockEncoding: Send + Sync {
	fn version(&self) -> u32;

	fn bind(
		&self,
		user: &[BlockField],
		config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError>;
}

pub trait BoundBlockEncoding: Send + Sync {
	fn stored_fields(&self) -> Vec<BlockField>;

	fn encode(&self, user: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, ValueError>;

	fn lookback(&self) -> Lookback;

	fn needs(&self, user: &[&str]) -> Vec<String>;

	fn decode_range(
		&self,
		version: u32,
		user: &[&str],
		stored: Vec<ArrayRef>,
		emit: Range<usize>,
	) -> Result<Vec<ArrayRef>, ValueError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lookback {
	Rows(usize),
	Chunk,
}

pub fn select_stored(
	name: &str,
	fields: &[BlockField],
	arrays: &[ArrayRef],
	needs: &[String],
) -> Result<Vec<ArrayRef>, ValueError> {
	let differ = || -> ValueError {
		BlockEncodingError::StoredFieldsDiffer {
			name: name.to_string(),
		}
		.into()
	};
	if fields.len() != arrays.len() {
		return Err(differ());
	}
	let names = NameLookup::new(fields.iter().map(|field| field.name.as_str()));
	needs.iter().map(|need| names.first(need).map(|index| arrays[index].clone()).ok_or_else(differ)).collect()
}
