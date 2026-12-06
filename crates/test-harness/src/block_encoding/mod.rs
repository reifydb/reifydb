// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use reifydb_extension::block_encoding::{BlockEncoding, BoundBlockEncoding, error::BlockEncodingError};
use reifydb_value::{error::ValueError, value::Value};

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
		user: &[FieldRef],
		config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		let column = match config {
			[(key, Value::Utf8(column))] if key == "column" => column.clone(),
			_ => return Err(invalid(format!("expects exactly `column`, got {config:?}")).into()),
		};
		let field = user
			.iter()
			.find(|field| field.name() == &column)
			.ok_or_else(|| invalid(format!("`{column}` is not a column of the series")))?;
		if field.data_type() != &DataType::Int64 || field.is_nullable() {
			return Err(invalid(format!("`{column}` must be int64, found {}", field.data_type())).into());
		}
		let stored_name = format!("{column}_delta");
		if user.iter().any(|field| field.name() == &stored_name) {
			return Err(invalid(format!("`{stored_name}` is already a column of the series")).into());
		}
		let stored = user
			.iter()
			.map(|field| match field.name() == &column {
				true => Arc::new(Field::new(&stored_name, DataType::Int64, false)),
				false => Arc::clone(field),
			})
			.collect();
		Ok(Box::new(BoundDelta {
			version: self.version,
			column,
			stored_name,
			user: user.to_vec(),
			stored,
		}))
	}
}

struct BoundDelta {
	version: u32,
	column: String,
	stored_name: String,
	user: Vec<FieldRef>,
	stored: Vec<FieldRef>,
}

impl BoundBlockEncoding for BoundDelta {
	fn stored_fields(&self) -> Vec<FieldRef> {
		self.stored.clone()
	}

	fn encode(&self, user: RecordBatch) -> Result<RecordBatch, ValueError> {
		reshape(&user, &self.column, &self.stored, encode_deltas)
	}

	fn decode(&self, version: u32, stored: RecordBatch) -> Result<RecordBatch, ValueError> {
		if version == 0 || version > self.version {
			return Err(
				invalid(format!("cannot decode version {version}, knows 1 to {}", self.version)).into()
			);
		}
		reshape(&stored, &self.stored_name, &self.user, decode_deltas)
	}
}

fn invalid(reason: String) -> BlockEncodingError {
	BlockEncodingError::InvalidConfig {
		name: DELTA.to_string(),
		reason,
	}
}

fn reshape(
	batch: &RecordBatch,
	from: &str,
	fields: &[FieldRef],
	step: fn(&[i64]) -> Vec<i64>,
) -> Result<RecordBatch, ValueError> {
	let source = batch
		.column_by_name(from)
		.and_then(|array| array.as_any().downcast_ref::<Int64Array>())
		.ok_or_else(|| invalid(format!("block has no int64 column `{from}`")))?;
	let changed: ArrayRef = Arc::new(Int64Array::from(step(source.values())));
	let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
	let index = batch.schema().index_of(from).map_err(|e| invalid(e.to_string()))?;
	columns[index] = changed;
	RecordBatch::try_new(Arc::new(Schema::new(fields.to_vec())), columns).map_err(|e| invalid(e.to_string()).into())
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
