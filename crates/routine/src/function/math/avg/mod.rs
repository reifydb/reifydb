// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod accumulator;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::value::column::factory::{decimal_with_bitvec, float32_with_bitvec, float64_with_bitvec};
use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, broadcast::row_of,
	context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	error::TypeError,
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::{precision::Precision, scale::Scale},
		container::{decimal_array::decimals, wide_int_array::wides},
		decimal::Decimal,
		value_type::{ValueType, input_types::InputTypes},
	},
};

use crate::function::{
	math::{
		avg::accumulator::AvgAccumulator,
		sum::value::{declared_split_type, input_type, not_numeric, stored},
	},
	support::{
		division_scale::DivisionScale,
		numeric::{finite, finite_f32},
		options::{Options, Unwrapped, optional_return_type, unwrap_options},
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

fn average_column(name: &str, input_scale: u8, values: Vec<Decimal>, valids: Vec<bool>) -> (FieldRef, ArrayRef) {
	let ValueType::Decimal {
		precision,
		scale,
	} = avg_decimal_type(values.iter().map(Decimal::scale).fold(input_scale, u8::max))
	else {
		unreachable!("an average of integers or decimals is a decimal")
	};
	decimal_with_bitvec(name, precision, scale, values, valids)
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
				actual: mismatched_type(ctx, index, value),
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
				actual: mismatched_type(ctx, index, value),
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

macro_rules! exec_int_arm {
	($container:expr, $row_count:expr, $sums:expr, $counts:expr, $overflow:expr) => {{
		let values = $container;
		for i in 0..$row_count {
			if let Some(value) = values.get(row_of(values.len(), i)) {
				$sums[i] = $sums[i].checked_add(&Decimal::from(value.clone())).ok_or_else($overflow)?;
				$counts[i] += 1;
			}
		}
	}};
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

	fn return_type_of(&self, args: &[(ValueType, bool)]) -> ValueType {
		let bare: Vec<ValueType> = args.iter().map(|(value_type, _)| value_type.clone()).collect();
		optional_return_type(self.return_type(&bare), args)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let unwrapped = match unwrap_options(self, ctx, args)? {
			Options::AllNone(column) => return Ok(column),
			Options::Rows(unwrapped) => unwrapped,
		};
		let row_count = ctx.row_count;
		let input_type = ColumnView::try_from(&unwrapped.args[0])?.get_type();
		let result_type = avg_return_type(&input_type);

		let result = match result_type {
			ValueType::Float32 => execute_float32(ctx, &unwrapped, row_count),
			ValueType::Float64 => execute_float64(ctx, &unwrapped, row_count),
			_ => execute_decimal(ctx, &unwrapped.args, row_count),
		}?;
		unwrapped.restore(result)
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let result_type = avg_return_type(&input_type(&args[0]));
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

fn execute_float32<'a>(
	ctx: &mut FunctionContext<'a>,
	unwrapped: &Unwrapped,
	row_count: usize,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let args = &unwrapped.args;
	let mut sums = vec![0.0f32; row_count];
	let mut counts = vec![0u32; row_count];

	for col in args.iter() {
		let data = ColumnView::try_from(col)?;
		if let ViewData::Float32(container) = &data.data {
			for i in 0..row_count {
				if let Some(value) = container.values().get(row_of(container.len(), i)) {
					sums[i] += *value;
					counts[i] += 1;
				}
			}
		} else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Float32],
				actual: data.get_type(),
			});
		}
	}

	let mut data = Vec::with_capacity(row_count);
	let mut valids = Vec::with_capacity(row_count);
	for i in 0..row_count {
		if counts[i] > 0 && unwrapped.is_defined(i) {
			data.push(finite_f32(&ctx.fragment, sums[i] / counts[i] as f32)?);
			valids.push(true);
		} else {
			data.push(0.0);
			valids.push(false);
		}
	}

	Ok(float32_with_bitvec(ctx.fragment.text(), data, valids))
}

fn execute_float64<'a>(
	ctx: &mut FunctionContext<'a>,
	unwrapped: &Unwrapped,
	row_count: usize,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let args = &unwrapped.args;
	let mut sums = vec![0.0f64; row_count];
	let mut counts = vec![0u32; row_count];

	for col in args.iter() {
		let data = ColumnView::try_from(col)?;
		if let ViewData::Float64(container) = &data.data {
			for i in 0..row_count {
				if let Some(value) = container.values().get(row_of(container.len(), i)) {
					sums[i] += *value;
					counts[i] += 1;
				}
			}
		} else {
			return Err(RoutineError::FunctionInvalidArgumentType {
				function: ctx.fragment.clone(),
				argument_index: 0,
				expected: vec![ValueType::Float64],
				actual: data.get_type(),
			});
		}
	}

	let mut data = Vec::with_capacity(row_count);
	let mut valids = Vec::with_capacity(row_count);
	for i in 0..row_count {
		if counts[i] > 0 && unwrapped.is_defined(i) {
			data.push(finite(&ctx.fragment, sums[i] / counts[i] as f64)?);
			valids.push(true);
		} else {
			data.push(0.0);
			valids.push(false);
		}
	}

	Ok(float64_with_bitvec(ctx.fragment.text(), data, valids))
}

fn execute_decimal<'a>(
	ctx: &mut FunctionContext<'a>,
	args: &[(FieldRef, ArrayRef)],
	row_count: usize,
) -> Result<(FieldRef, ArrayRef), RoutineError> {
	let mut sums: Vec<Decimal> = vec![Decimal::zero(); row_count];
	let mut counts = vec![0u64; row_count];
	let columns = args.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, _>>()?;
	let input_scale = columns
		.iter()
		.filter_map(|col| match col.get_type() {
			ValueType::Decimal {
				scale,
				..
			} => Some(scale.value()),
			_ => None,
		})
		.fold(0, u8::max);
	let function = ctx.fragment.clone();
	let overflow = || avg_overflow(&function, input_scale);

	for (col_idx, data) in columns.iter().enumerate() {
		match &data.data {
			ViewData::Int8(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Int16(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Int32(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Int64(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Int128(container) => {
				let values = wides::<i128>(container);
				exec_int_arm!(values, row_count, sums, counts, overflow)
			}
			ViewData::Uint8(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Uint16(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Uint32(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Uint64(container) => {
				exec_int_arm!(container.values(), row_count, sums, counts, overflow)
			}
			ViewData::Uint128(container) => {
				let values = wides::<u128>(container);
				exec_int_arm!(values, row_count, sums, counts, overflow)
			}
			ViewData::Decimal(container) => {
				let values = decimals(container);
				for i in 0..row_count {
					if let Some(value) = values.get(row_of(values.len(), i)) {
						sums[i] = sums[i].checked_add(value).ok_or_else(overflow)?;
						counts[i] += 1;
					}
				}
			}
			_ => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: col_idx,
					expected: InputTypes::numeric().expected_at(0).to_vec(),
					actual: data.get_type(),
				});
			}
		}
	}

	let mut out = Vec::with_capacity(row_count);
	let mut valids = Vec::with_capacity(row_count);
	for i in 0..row_count {
		if counts[i] > 0 {
			out.push(average(&ctx.fragment, &sums[i], counts[i], input_scale)?);
			valids.push(true);
		} else {
			out.push(Decimal::zero());
			valids.push(false);
		}
	}

	Ok(average_column(ctx.fragment.text(), input_scale, out, valids))
}

impl Function for Avg {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar, FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::AtLeast(1)
	}

	fn accumulator(
		&self,
		ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(AvgAccumulator::new(ctx.fragment.clone(), declared_split_type(ctx, 0)))))
	}
}
