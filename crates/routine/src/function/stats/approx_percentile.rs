// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::{builder::ColumnBuilder, factory::none_typed, nulls::split_nulls};
use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, broadcast::row_of, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	container::digest_array,
	digest::DigestError,
	value_type::{ValueType, input_types::InputTypes},
};

use crate::function::{
	math::sum::value::input_type,
	support::coerce::{bare_type, option_if_any_nullable},
};

pub struct ApproxPercentile {
	info: RoutineInfo,
}

impl Default for ApproxPercentile {
	fn default() -> Self {
		Self::new()
	}
}

impl ApproxPercentile {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("stats::approx_percentile"),
		}
	}
}

fn output_type(input: &ValueType) -> ValueType {
	match input {
		ValueType::Option(inner) => output_type(inner),
		ValueType::Digest {
			inner,
			..
		} if **inner == ValueType::Duration => ValueType::Duration,
		_ => ValueType::Float64,
	}
}

fn failed(ctx: &FunctionContext, reason: String) -> RoutineError {
	RoutineError::FunctionExecutionFailed {
		function: ctx.fragment.clone(),
		reason,
	}
}

fn percentile_at(ctx: &FunctionContext, p: &ColumnView, row: usize) -> Result<f64, RoutineError> {
	let value = p.get_value(row);
	let number = match &value {
		Value::Float32(v) => Some(f64::from(v.value())),
		Value::Float64(v) => Some(v.value()),
		Value::Int8(v) => Some(f64::from(*v)),
		Value::Int16(v) => Some(f64::from(*v)),
		Value::Int32(v) => Some(f64::from(*v)),
		Value::Int64(v) => Some(*v as f64),
		Value::Int128(v) => Some(*v as f64),
		Value::Uint8(v) => Some(f64::from(*v)),
		Value::Uint16(v) => Some(f64::from(*v)),
		Value::Uint32(v) => Some(f64::from(*v)),
		Value::Uint64(v) => Some(*v as f64),
		Value::Uint128(v) => Some(*v as f64),
		Value::Decimal(v) => Some(v.to_f64()),
		_ => None,
	};
	let number = number.ok_or_else(|| failed(ctx, format!("p {value} cannot be read as a number")))?;
	if !(0.0..=1.0).contains(&number) {
		return Err(failed(ctx, DigestError::PercentileOutOfRange.to_string()));
	}
	Ok(number)
}

fn percentile_of(ctx: &FunctionContext, value: &Value) -> Result<f64, RoutineError> {
	let number = match value {
		Value::Float32(v) => Some(f64::from(v.value())),
		Value::Float64(v) => Some(v.value()),
		Value::Int8(v) => Some(f64::from(*v)),
		Value::Int16(v) => Some(f64::from(*v)),
		Value::Int32(v) => Some(f64::from(*v)),
		Value::Int64(v) => Some(*v as f64),
		Value::Int128(v) => Some(*v as f64),
		Value::Uint8(v) => Some(f64::from(*v)),
		Value::Uint16(v) => Some(f64::from(*v)),
		Value::Uint32(v) => Some(f64::from(*v)),
		Value::Uint64(v) => Some(*v as f64),
		Value::Uint128(v) => Some(*v as f64),
		Value::Decimal(v) => Some(v.to_f64()),
		_ => None,
	};
	let number = number.ok_or_else(|| failed(ctx, format!("p {value} cannot be read as a number")))?;
	if !(0.0..=1.0).contains(&number) {
		return Err(failed(ctx, DigestError::PercentileOutOfRange.to_string()));
	}
	Ok(number)
}

impl<'a> Routine<FunctionContext<'a>> for ApproxPercentile {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().map(output_type).unwrap_or(ValueType::Float64)
	}

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		let bare: Vec<ValueType> = args.iter().map(|(value_type, _)| value_type.clone()).collect();
		option_if_any_nullable(self.return_type(&bare), args)
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let digest_column = ColumnView::try_from(&args[0])?;
		let percentile_column = ColumnView::try_from(&args[1])?;
		let (digest_bare, _) = split_nulls(args[0].clone())?;
		let (percentile_bare, _) = split_nulls(args[1].clone())?;
		let digest_data = ColumnView::try_from(&digest_bare)?;
		let percentile_data = ColumnView::try_from(&percentile_bare)?;

		let row_count = ctx.row_count;
		let container = match &digest_data.data {
			ViewData::Digest {
				container,
				..
			} => container,
			_ if args.len() == 2 && digest_column.is_untyped_none() => {
				return Ok(none_typed(ctx.fragment.text(), ValueType::Float64, row_count));
			}
			_ => {
				return Err(failed(
					ctx,
					format!(
						"a {} input needs an accuracy and is only supported inside window or aggregate",
						bare_type(&digest_data)
					),
				));
			}
		};

		if args.len() == 3 {
			return Err(failed(
				ctx,
				"accuracy comes from the digest type, remove the argument".to_string(),
			));
		}

		let result_type = output_type(&digest_data.get_type());
		if percentile_column.is_untyped_none() {
			return Ok(none_typed(ctx.fragment.text(), result_type, row_count));
		}

		if !percentile_data.get_type().is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: percentile_data.get_type(),
			});
		}

		let mut result = ColumnBuilder::with_capacity(result_type, row_count);
		for row in 0..row_count {
			let digest_row = row_of(digest_column.len(), row);
			let percentile_row = row_of(percentile_column.len(), row);
			if !digest_column.is_defined(digest_row) || !percentile_column.is_defined(percentile_row) {
				result.push_none();
				continue;
			}
			let p = percentile_at(ctx, &percentile_data, percentile_row)?;
			let digest = digest_array::get(container, digest_row)
				.unwrap_or_else(|| panic!("defined digest row {digest_row} holds no digest"));
			let value = digest.percentile_value(p).map_err(|error| failed(ctx, error.to_string()))?;
			result.push_value(value);
		}

		Ok(result.finish(ctx.fragment.text()))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let result_type = match &args[0] {
			Value::Digest(_) => output_type(&args[0].get_type()),
			Value::None {
				inner: inner @ ValueType::Digest {
					..
				},
			} => output_type(inner),
			Value::None {
				inner: ValueType::Any,
			} if args.len() == 2 => return Ok(Value::none_of(ValueType::Float64)),
			other => {
				return Err(failed(
					ctx,
					format!(
						"a {} input needs an accuracy and is only supported inside window or aggregate",
						input_type(other)
					),
				));
			}
		};

		if args.len() == 3 {
			return Err(failed(
				ctx,
				"accuracy comes from the digest type, remove the argument".to_string(),
			));
		}

		if matches!(
			&args[1],
			Value::None {
				inner: ValueType::Any
			}
		) {
			return Ok(Value::none_of(result_type));
		}

		if !input_type(&args[1]).is_number() {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 1,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: input_type(&args[1]),
			});
		}

		let (Value::Digest(digest), false) = (&args[0], matches!(&args[1], Value::None { .. })) else {
			return Ok(Value::none_of(result_type));
		};
		let p = percentile_of(ctx, &args[1])?;
		digest.percentile_value(p).map_err(|error| failed(ctx, error.to_string()))
	}
}

impl Function for ApproxPercentile {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Range(2, 3)
	}
}
