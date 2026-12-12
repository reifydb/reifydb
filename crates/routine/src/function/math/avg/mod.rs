// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod accumulator;

use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::function::{
	math::{
		avg::accumulator::AvgAccumulator,
		sum::value::{accumulator_field, declared_split_type, not_numeric, stored},
	},
	support::{
		division_scale::DivisionScale,
		numeric::{finite, finite_f32},
		options::optional_return_type,
	},
};

pub struct Avg {
	info: RoutineInfo,
}

impl Default for Avg {
	fn default() -> Self {
		Self::new()
	}
}

impl Avg {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::avg"),
		}
	}
}

fn avg_decimal_type(input_scale: u8) -> ValueType {
	ValueType::decimal(Precision::MAX, Scale::new(input_scale.max(DivisionScale::MIN.scale())))
}

fn avg_return_type(input_type: &ValueType) -> ValueType {
	match input_type {
		ValueType::Float32 => ValueType::Float32,
		ValueType::Float64 => ValueType::Float64,
		ValueType::Decimal {
			scale,
			..
		} => avg_decimal_type(scale.value()),
		_ => avg_decimal_type(0),
	}
}

fn avg_overflow(function: &Fragment, input_scale: u8) -> RoutineError {
	TypeError::NumberOutOfRange {
		target: avg_decimal_type(input_scale),
		fragment: function.clone(),
		descriptor: None,
	}
	.into()
}

fn average(function: &Fragment, sum: &Decimal, count: u64, input_scale: u8) -> Result<Decimal, RoutineError> {
	sum.checked_div(&Decimal::from(count)).ok_or_else(|| avg_overflow(function, input_scale))
}

pub(crate) fn whole(value: &Value) -> Option<Decimal> {
	match value {
		Value::Int8(v) => Some(Decimal::from(*v)),
		Value::Int16(v) => Some(Decimal::from(*v)),
		Value::Int32(v) => Some(Decimal::from(*v)),
		Value::Int64(v) => Some(Decimal::from(*v)),
		Value::Int128(v) => Some(Decimal::from(*v)),
		Value::Uint8(v) => Some(Decimal::from(*v)),
		Value::Uint16(v) => Some(Decimal::from(*v)),
		Value::Uint32(v) => Some(Decimal::from(*v)),
		Value::Uint64(v) => Some(Decimal::from(*v)),
		Value::Uint128(v) => Some(Decimal::from(*v)),
		_ => None,
	}
}

fn mismatched_type(ctx: &FunctionContext, argument_index: usize, value: &Value) -> ValueType {
	match (declared_split_type(ctx, argument_index), value) {
		(
			_,
			Value::None {
				..
			},
		)
		| (None, _) => value.get_type(),
		(Some(declared), _) => declared,
	}
}

fn value_float32(ctx: &FunctionContext, args: &[Value]) -> Result<Value, RoutineError> {
	let mut sum = 0.0f32;
	for (index, value) in args.iter().enumerate() {
		let Value::Float32(value) = value else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Float32],
				actual: TypeSpec::bare(mismatched_type(ctx, index, value)),
			});
		};
		sum += value.value();
	}
	Ok(Value::float32(finite_f32(&ctx.fragment, sum / args.len() as f32)?))
}

fn value_float64(ctx: &FunctionContext, args: &[Value]) -> Result<Value, RoutineError> {
	let mut sum = 0.0f64;
	for (index, value) in args.iter().enumerate() {
		let Value::Float64(value) = value else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Float64],
				actual: TypeSpec::bare(mismatched_type(ctx, index, value)),
			});
		};
		sum += value.value();
	}
	Ok(Value::float64(finite(&ctx.fragment, sum / args.len() as f64)?))
}

fn value_decimal(ctx: &FunctionContext, args: &[Value]) -> Result<Value, RoutineError> {
	let input_scale = args
		.iter()
		.filter_map(|value| match value {
			Value::Decimal(value) => Some(value.scale()),
			_ => None,
		})
		.fold(0, u8::max);
	let overflow = || avg_overflow(&ctx.fragment, input_scale);

	let mut sum = Decimal::zero();
	for (index, value) in args.iter().enumerate() {
		let addend = match value {
			Value::Decimal(value) => value.clone(),
			other => whole(other).ok_or_else(|| {
				not_numeric(&ctx.fragment, index, other, declared_split_type(ctx, index).as_ref())
			})?,
		};
		sum = sum.checked_add(&addend).ok_or_else(overflow)?;
	}

	let average = average(&ctx.fragment, &sum, args.len() as u64, input_scale)?;
	let scale = average.scale().max(input_scale).max(DivisionScale::MIN.scale());
	Ok(Value::Decimal(stored(scale, average)))
}

impl<'a> Routine<FunctionContext<'a>> for Avg {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().map(avg_return_type).unwrap_or_else(|| avg_decimal_type(0))
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn return_type_of(&self, args: &[TypeSpec]) -> TypeSpec {
		let bare: Vec<ValueType> = args.iter().map(|arg| arg.value_type.clone()).collect();
		optional_return_type(self.return_type(&bare), args)
	}

	fn execute(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let result_type = avg_return_type(&args[0].get_type());
		if args.iter().any(|value| matches!(value, Value::None { .. })) {
			return Ok(Value::none_of(result_type));
		}

		match result_type {
			ValueType::Float32 => value_float32(ctx, args),
			ValueType::Float64 => value_float64(ctx, args),
			_ => value_decimal(ctx, args),
		}
	}
}

impl Function for Avg {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar, FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::AtLeast(1)
	}

	fn accumulator_output(
		&self,
		_call: &Fragment,
		input: &FieldType,
		_literals: &[LiteralArgument],
	) -> Result<FieldType, RoutineError> {
		Ok(accumulator_field(input, |value_type| avg_return_type(&value_type)))
	}

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(AvgAccumulator::new(ctx.fragment.clone(), declared_split_type(ctx, 0)))))
	}
}
