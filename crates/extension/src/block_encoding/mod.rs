// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
pub mod registry;

use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::field::{FieldType, from_field},
	},
};
use vortex_array::ArrayRef;

#[derive(Clone, Debug, PartialEq)]
pub struct BlockField {
	pub name: String,
	pub field_type: FieldType,
	pub nullable: bool,
}

impl BlockField {
	pub fn from_field(field: &FieldRef) -> Result<Self, ValueError> {
		Ok(Self {
			name: field.name().clone(),
			field_type: from_field(field)?,
			nullable: field.is_nullable(),
		})
	}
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
