// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::{self, discriminant};

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::{
	metrics::heap::HeapSize,
	value::column::{
		builder::ColumnBuilder,
		nulls::split_nulls,
		view::group_by::{GroupId, GroupRows, GroupSlots},
	},
};
use reifydb_routine_abi::{
	Accumulator, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo, broadcast::row_of,
	context::FunctionContext, error::RoutineError,
};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::{decimal_array::decimal_at, temporal_array::durations, wide_int_array::wides},
		decimal::Decimal,
		value_type::{ValueType, input_types::InputTypes},
	},
};

use crate::function::{
	math::sum::value::{
		declared_input_type, declared_split_type, first_input_type, fitted, not_numeric, optional_if_none,
	},
	support::coerce::bare_type,
};

pub struct Max {
	info: RoutineInfo,
}

impl Default for Max {
	fn default() -> Self {
		Self::new()
	}
}

impl Max {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::max"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Max {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types.first().cloned().unwrap_or(ValueType::Float64)
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let columns = args.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, _>>()?;
		let all_durations = columns.iter().all(|col| col.get_type() == ValueType::Duration);
		for (i, col) in columns.iter().enumerate() {
			if !all_durations && !col.get_type().is_number() {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: ctx.fragment.clone(),
					argument_index: i,
					expected: InputTypes::numeric().expected_at(0).to_vec(),
					actual: col.get_type(),
				});
			}
		}

		let row_count = ctx.row_count;
		let input_type = columns[0].get_type();
		let mut data = ColumnBuilder::with_capacity(input_type, row_count);

		for i in 0..row_count {
			let mut row_max: Option<Value> = None;
			for col in columns.iter() {
				let row = row_of(col.len(), i);
				if col.is_defined(row) {
					let val = col.get_value(row);
					row_max = Some(match row_max {
						Some(current) if val > current => val,
						Some(current) => current,
						None => val,
					});
				}
			}
			data.push_value(row_max.unwrap_or(Value::none()));
		}

		Ok(data.finish(ctx.fragment.text()))
	}

	fn execute_value(&self, ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let all_durations = args.iter().all(|value| matches!(value, Value::Duration(_)));
		for (i, value) in args.iter().enumerate() {
			if !all_durations && !value.get_type().is_number() {
				return Err(not_numeric(&ctx.fragment, i, value, declared_split_type(ctx, i).as_ref()));
			}
		}

		let mut row_max = &args[0];
		for value in &args[1..] {
			if value > row_max {
				row_max = value;
			}
		}

		Ok(fitted(&args[0].get_type(), row_max.clone()))
	}
}

impl Function for Max {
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
		Ok(Some(Box::new(MaxAccumulator::new(ctx.fragment.clone(), declared_split_type(ctx, 0)))))
	}
}

struct MaxAccumulator {
	function: Fragment,
	pub maxs: GroupSlots<Value>,
	input_type: Option<ValueType>,
	declared: Option<ValueType>,
}

impl MaxAccumulator {
	pub fn new(function: Fragment, declared: Option<ValueType>) -> Self {
		Self {
			function,
			maxs: GroupSlots::new(),
			input_type: None,
			declared,
		}
	}
}

macro_rules! max_arm {
	($self:expr, $column:expr, $groups:expr, $container:expr, $variant:ident) => {
		for &(group, ref indices) in $groups.iter() {
			let mut max = None;
			for &i in indices {
				if $column.is_defined(i) {
					if let Some(&val) = $container.get(i) {
						max = Some(match max {
							Some(current) if val > current => val,
							Some(current) => current,
							None => val,
						});
					}
				}
			}
			if let Some(v) = max {
				let merged = match $self.maxs.remove(group) {
					Some(Value::$variant(prev)) if prev > v => prev,
					_ => v,
				};
				$self.maxs.insert(group, Value::$variant(merged));
			} else {
				$self.maxs.or_insert(group, Value::none());
			}
		}
	};
}

impl Accumulator for MaxAccumulator {
	fn heap_size(&self) -> usize {
		self.maxs.heap_size()
	}

	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let column = ColumnView::try_from(&args[0])?;
		let (bare, _) = split_nulls(args[0].clone())?;
		let data = ColumnView::try_from(&bare)?;

		if self.input_type.is_none() {
			self.input_type = Some(bare_type(&data));
		}

		match &data.data {
			ViewData::Int8(container) => {
				max_arm!(self, column, groups, container.values(), Int8);
				Ok(())
			}
			ViewData::Int16(container) => {
				max_arm!(self, column, groups, container.values(), Int16);
				Ok(())
			}
			ViewData::Int32(container) => {
				max_arm!(self, column, groups, container.values(), Int32);
				Ok(())
			}
			ViewData::Int64(container) => {
				max_arm!(self, column, groups, container.values(), Int64);
				Ok(())
			}
			ViewData::Int128(container) => {
				let values = wides::<i128>(container);
				max_arm!(self, column, groups, values, Int128);
				Ok(())
			}
			ViewData::Uint8(container) => {
				max_arm!(self, column, groups, container.values(), Uint8);
				Ok(())
			}
			ViewData::Uint16(container) => {
				max_arm!(self, column, groups, container.values(), Uint16);
				Ok(())
			}
			ViewData::Uint32(container) => {
				max_arm!(self, column, groups, container.values(), Uint32);
				Ok(())
			}
			ViewData::Uint64(container) => {
				max_arm!(self, column, groups, container.values(), Uint64);
				Ok(())
			}
			ViewData::Uint128(container) => {
				let values = wides::<u128>(container);
				max_arm!(self, column, groups, values, Uint128);
				Ok(())
			}
			ViewData::Float32(container) => {
				for &(group, ref indices) in groups.iter() {
					let mut max: Option<f32> = None;
					for &i in indices {
						if column.is_defined(i)
							&& let Some(&val) = container.values().get(i)
						{
							max = Some(match max {
								Some(current) => f32::max(current, val),
								None => val,
							});
						}
					}
					if let Some(v) = max {
						let merged = match self.maxs.remove(group) {
							Some(Value::Float32(prev)) => f32::max(prev.value(), v),
							_ => v,
						};
						self.maxs.insert(group, Value::float32(merged));
					} else {
						self.maxs.or_insert(group, Value::none());
					}
				}
				Ok(())
			}
			ViewData::Float64(container) => {
				for &(group, ref indices) in groups.iter() {
					let mut max: Option<f64> = None;
					for &i in indices {
						if column.is_defined(i)
							&& let Some(&val) = container.values().get(i)
						{
							max = Some(match max {
								Some(current) => f64::max(current, val),
								None => val,
							});
						}
					}
					if let Some(v) = max {
						let merged = match self.maxs.remove(group) {
							Some(Value::Float64(prev)) => f64::max(prev.value(), v),
							_ => v,
						};
						self.maxs.insert(group, Value::float64(merged));
					} else {
						self.maxs.or_insert(group, Value::none());
					}
				}
				Ok(())
			}
			ViewData::Decimal(container) => {
				for &(group, ref indices) in groups.iter() {
					let mut max: Option<Decimal> = None;
					for &i in indices {
						if column.is_defined(i)
							&& let Some(val) = decimal_at(container, i)
						{
							max = Some(match max {
								Some(current) if val > current => val,
								Some(current) => current,
								None => val,
							});
						}
					}
					if let Some(v) = max {
						let merged = match self.maxs.remove(group) {
							Some(Value::Decimal(prev)) if prev > v => prev,
							_ => v,
						};
						self.maxs.insert(group, Value::Decimal(merged));
					} else {
						self.maxs.or_insert(group, Value::none());
					}
				}
				Ok(())
			}
			ViewData::Duration(container) => {
				let values = durations(container);
				for &(group, ref indices) in groups.iter() {
					let best = indices
						.iter()
						.filter(|&&i| column.is_defined(i))
						.map(|&i| values[i])
						.reduce(|current, val| {
							if val > current {
								val
							} else {
								current
							}
						});
					if let Some(v) = best {
						let merged = match self.maxs.remove(group) {
							Some(Value::Duration(prev)) if prev > v => prev,
							_ => v,
						};
						self.maxs.insert(group, Value::Duration(merged));
					} else {
						self.maxs.or_insert(group, Value::none());
					}
				}
				Ok(())
			}
			_ => Err(RoutineError::FunctionInvalidArgumentType {
				function: self.function.clone(),
				argument_index: 0,
				expected: InputTypes::numeric().expected_at(0).to_vec(),
				actual: data.get_type(),
			}),
		}
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let ty = self.input_type.take().unwrap_or(ValueType::Float64);
		let mut keys = Vec::with_capacity(self.maxs.len());
		let mut data = ColumnBuilder::with_capacity(ty, self.maxs.len());

		for (key, max) in mem::take(&mut self.maxs) {
			keys.push(key);
			data.push_value(max);
		}

		Ok((keys, data.finish(self.kind_name())))
	}

	fn update_value(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let value = &args[0];
		if self.input_type.is_none() {
			self.input_type = Some(first_input_type(self.declared.as_ref(), value));
		}

		match value {
			Value::None {
				inner,
			} if inner.is_number() || *inner == ValueType::Duration => {
				self.maxs.or_insert(gid, Value::none());
			}
			Value::Float32(v) => {
				let merged = match self.maxs.remove(gid) {
					Some(Value::Float32(prev)) => f32::max(prev.value(), v.value()),
					_ => v.value(),
				};
				self.maxs.insert(gid, Value::float32(merged));
			}
			Value::Float64(v) => {
				let merged = match self.maxs.remove(gid) {
					Some(Value::Float64(prev)) => f64::max(prev.value(), v.value()),
					_ => v.value(),
				};
				self.maxs.insert(gid, Value::float64(merged));
			}
			Value::Int8(_)
			| Value::Int16(_)
			| Value::Int32(_)
			| Value::Int64(_)
			| Value::Int128(_)
			| Value::Uint8(_)
			| Value::Uint16(_)
			| Value::Uint32(_)
			| Value::Uint64(_)
			| Value::Uint128(_)
			| Value::Decimal(_)
			| Value::Duration(_) => {
				let merged = match self.maxs.remove(gid) {
					Some(prev) if discriminant(&prev) == discriminant(value) && prev > *value => {
						prev
					}
					_ => value.clone(),
				};
				self.maxs.insert(gid, merged);
			}
			other => return Err(not_numeric(&self.function, 0, other, self.declared.as_ref())),
		}
		Ok(())
	}

	fn finalize_value(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		let ty = self
			.input_type
			.take()
			.or_else(|| declared_input_type(&mut self.declared))
			.unwrap_or(ValueType::Float64);
		let values: Vec<(GroupId, Value)> =
			mem::take(&mut self.maxs).into_iter().map(|(key, max)| (key, fitted(&ty, max))).collect();

		Ok((optional_if_none(ty, &values), values))
	}
}
