// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_value::value::{
	Value,
	digest::DigestError,
	value_type::{ValueType, input_types::InputTypes},
};

use crate::function::math::sum::value::input_type;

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
		ValueType::Option(Box::new(self.return_type(&bare)))
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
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
