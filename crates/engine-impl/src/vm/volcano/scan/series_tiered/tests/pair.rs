// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use reifydb_store_column_api::block_encoding::{
	BlockEncoding, BlockField, BoundBlockEncoding, Lookback, error::BlockEncodingError,
};
use reifydb_value::{error::ValueError, value::Value};
use vortex_array::{
	ArrayRef, IntoArray, VortexSessionExecute,
	arrays::PrimitiveArray,
	dtype::{DType, PType},
	legacy_session,
};

pub(crate) const PAIR: &str = "pair";

pub(crate) struct PairEncoding;

struct BoundPair {
	index: usize,
	fields: Vec<BlockField>,
}

impl BlockEncoding for PairEncoding {
	fn version(&self) -> u32 {
		1
	}

	fn bind(
		&self,
		user: &[BlockField],
		_config: &[(String, Value)],
	) -> Result<Box<dyn BoundBlockEncoding>, ValueError> {
		let index = user
			.iter()
			.position(|field| field.name == "value")
			.ok_or_else(|| invalid("no value column"))?;
		Ok(Box::new(BoundPair {
			index,
			fields: user.to_vec(),
		}))
	}
}

impl BoundBlockEncoding for BoundPair {
	fn stored_fields(&self) -> Vec<BlockField> {
		self.fields.clone()
	}

	fn encode(&self, mut user: Vec<ArrayRef>) -> Result<Vec<ArrayRef>, ValueError> {
		// Stored row i is stored row i-1 minus value i, so stored numbers never look like values and need one
		// row back.
		let values = int64s(&user[self.index])?;
		let mut stored: Vec<i64> = Vec::with_capacity(values.len());
		for (index, value) in values.iter().enumerate() {
			stored.push(match index {
				0 => value.wrapping_neg(),
				_ => stored[index - 1].wrapping_sub(*value),
			});
		}
		user[self.index] = PrimitiveArray::from_iter(stored).into_array();
		Ok(user)
	}

	fn lookback(&self) -> Lookback {
		Lookback::Rows(1)
	}

	fn needs(&self, user: &[&str]) -> Vec<String> {
		user.iter().map(|name| name.to_string()).collect()
	}

	fn decode_range(
		&self,
		_version: u32,
		user: &[&str],
		mut stored: Vec<ArrayRef>,
		emit: Range<usize>,
	) -> Result<Vec<ArrayRef>, ValueError> {
		if let Some(index) = user.iter().position(|name| *name == "value") {
			let pairs = int64s(&stored[index])?;
			let values: Vec<i64> = (0..pairs.len())
				.map(|row| match row {
					0 => pairs[0].wrapping_neg(),
					_ => pairs[row - 1].wrapping_sub(pairs[row]),
				})
				.collect();
			stored[index] = PrimitiveArray::from_iter(values).into_array();
		}
		stored.into_iter()
			.map(|array| array.slice(emit.clone()).map_err(|error| invalid(&error.to_string()).into()))
			.collect()
	}
}

fn int64s(array: &ArrayRef) -> Result<Vec<i64>, ValueError> {
	if !matches!(array.dtype(), DType::Primitive(PType::I64, _)) {
		return Err(invalid("value is not int64").into());
	}
	let primitive = array
		.clone()
		.execute::<PrimitiveArray>(&mut legacy_session().create_execution_ctx())
		.map_err(|error| invalid(&error.to_string()))?;
	Ok(primitive.as_slice::<i64>().to_vec())
}

fn invalid(reason: &str) -> BlockEncodingError {
	BlockEncodingError::InvalidConfig {
		name: PAIR.to_string(),
		reason: reason.to_string(),
	}
}
