// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{Array, ArrayRef, LargeStringArray};
use arrow_schema::FieldRef;
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	constraint::bytes::FieldBytes,
	value_type::ValueType,
};
use sha2::{Digest, Sha256};

use crate::function::support::column::utf8_column;

pub struct CryptoSha256 {
	info: RoutineInfo,
}

impl Default for CryptoSha256 {
	fn default() -> Self {
		Self::new()
	}
}

impl CryptoSha256 {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("crypto::sha256"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for CryptoSha256 {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Utf8
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let data = ColumnView::try_from(&args[0])?;
		let row_count = ctx.row_count;

		match &data.data {
			ViewData::Utf8 {
				container,
				..
			} => {
				let mut result_data = Vec::with_capacity(row_count);

				for i in 0..row_count {
					let src = row_of(container.len(), i);
					if src < container.len() {
						let original_str = container.value(src);
						let digest = Sha256::digest(original_str.as_bytes());
						let hex = digest.iter().map(|b| format!("{b:02x}")).collect::<String>();
						result_data.push(hex);
					} else {
						result_data.push(String::new());
					}
				}

				Ok(utf8_column(
					ctx.fragment.text(),
					FieldBytes::MAX,
					LargeStringArray::from(result_data),
				))
			}
			_ => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: data.get_type(),
			}),
		}
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		match &args[0] {
			Value::Utf8(text) => Ok(Value::Utf8(
				Sha256::digest(text.as_bytes()).iter().map(|b| format!("{b:02x}")).collect::<String>(),
			)),
			other => Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Utf8],
				actual: other.get_type(),
			}),
		}
	}
}

impl Function for CryptoSha256 {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}
