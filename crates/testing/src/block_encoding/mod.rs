// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb_store_column_api::block_encoding::{
	BlockEncoding, BlockField, BoundBlockEncoding, Lookback, error::BlockEncodingError,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::{
	ArrayRef, IntoArray, VortexSessionExecute,
	arrays::PrimitiveArray,
	dtype::{DType, PType},
	legacy_session,
};

pub const DELTA: &str = "delta";

pub struct DeltaEncoding {
	version: u32,
}

impl DeltaEncoding {
	pub fn new() -> Self {
		Self::with_version(1)
	}

	pub fn with_version(version: u32) -> Self {
		Self {
			version,
		}
	}
}

impl Default for DeltaEncoding {
	fn default() -> Self {
		Self::new()
	}
}

impl BlockEncoding for DeltaEncoding {
	fn version(&self) -> u32 {
		self.version
	}

	fn bind(
		&self,
		user: &[BlockField],
		config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		let column = match config {
			[(key, Value::Utf8(column))] if key == "column" => column.clone(),
			_ => return Err(invalid(format!("expects exactly `column`, got {config:?}")).into()),
		};
		let index = user
			.iter()
			.position(|field| field.name == column)
			.ok_or_else(|| invalid(format!("`{column}` is not a column of the series")))?;
		let field = &user[index];
		if field.field_type.value_type != ValueType::Int64 || field.nullable {
			return Err(invalid(format!(
				"`{column}` must be int64, found {}",
				field.field_type.value_type
			))
			.into());
		}
		let stored_name = format!("{column}_delta");
		if user.iter().any(|field| field.name == stored_name) {
			return Err(invalid(format!("`{stored_name}` is already a column of the series")).into());
		}
		let mut stored = user.to_vec();
		stored[index] = BlockField {
			name: stored_name.clone(),
			field_type: FieldType::from(ValueType::Int64),
			nullable: false,
		};
		Ok(Box::new(BoundDelta {
			version: self.version,
			index,
			column,
			stored_name,
			stored,
			width: user.len(),
		}))
	}
}

struct BoundDelta {
	version: u32,
	index: usize,
	column: String,
	stored_name: String,
	stored: Vec<BlockField>,
	width: usize,
}

impl BoundBlockEncoding for BoundDelta {
	fn stored_fields(&self) -> Vec<BlockField> {
		self.stored.clone()
	}

	fn encode(&self, user: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, ValueError> {
		reshape(user, self.width, self.index, &self.column, encode_deltas)
	}

	fn lookback(&self) -> Lookback {
		Lookback::Chunk
	}

	fn needs(&self, user: &[&str]) -> Vec<String> {
		user.iter()
			.map(|name| match *name == self.column {
				true => self.stored_name.clone(),
				false => name.to_string(),
			})
			.collect()
	}

	fn decode_range(
		&self,
		version: u32,
		user: &[&str],
		stored: Vec<ArrayRef>,
		emit: Range<usize>,
	) -> Result<Vec<ArrayRef>, ValueError> {
		if version == 0 || version > self.version {
			return Err(
				invalid(format!("cannot decode version {version}, knows 1 to {}", self.version)).into()
			);
		}
		let decoded = match user.iter().position(|name| *name == self.column) {
			Some(index) => reshape(stored, user.len(), index, &self.stored_name, decode_deltas)?,
			None => stored,
		};
		decoded.into_iter()
			.map(|array| array.slice(emit.clone()).map_err(|err| invalid(err.to_string()).into()))
			.collect()
	}
}

fn invalid(reason: String) -> BlockEncodingError {
	BlockEncodingError::InvalidConfig {
		name: DELTA.to_string(),
		reason,
	}
}

fn reshape(
	mut arrays: Vec<ArrayRef>,
	width: usize,
	index: usize,
	from: &str,
	step: fn(&[i64]) -> Vec<i64>,
) -> Result<Vec<ArrayRef>, ValueError> {
	let missing = || invalid(format!("block has no int64 column `{from}`"));
	if arrays.len() != width {
		return Err(invalid(format!("block has {} columns, expected {width}", arrays.len())).into());
	}
	if !matches!(arrays[index].dtype(), DType::Primitive(PType::I64, _)) {
		return Err(missing().into());
	}
	let source = arrays[index]
		.clone()
		.execute::<PrimitiveArray>(&mut legacy_session().create_execution_ctx())
		.map_err(|err| invalid(err.to_string()))?;
	arrays[index] = PrimitiveArray::from_iter(step(source.as_slice::<i64>())).into_array();
	Ok(arrays)
}

fn encode_deltas(values: &[i64]) -> Vec<i64> {
	(0..values.len())
		.map(|i| match i {
			0 => values[0],
			_ => values[i].wrapping_sub(values[i - 1]),
		})
		.collect()
}

fn decode_deltas(stored: &[i64]) -> Vec<i64> {
	let mut out: Vec<i64> = Vec::with_capacity(stored.len());
	for (i, &step) in stored.iter().enumerate() {
		let value = match i {
			0 => step,
			_ => out[i - 1].wrapping_add(step),
		};
		out.push(value);
	}
	out
}

#[cfg(test)]
mod tests;
