// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
pub mod registry;

use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::field::FieldType,
	},
};
use vortex_array::ArrayRef;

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

	fn decode(&self, version: u32, stored: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, ValueError>;
}
