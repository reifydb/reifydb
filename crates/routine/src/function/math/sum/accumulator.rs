// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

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
use reifydb_routine_abi::{Accumulator, error::RoutineError};
use reifydb_value::{
	error::TypeError,
	fragment::Fragment,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		constraint::precision::Precision,
		container::{decimal_array::decimals, wide_int_array::wides},
		decimal::Decimal,
		value_type::{ValueType, input_types::InputTypes},
	},
};

use crate::function::{
	math::sum::sum_type,
	support::{
		coerce::bare_type,
		numeric::{finite, finite_f32},
	},
};

pub(crate) struct SumAccumulator {
	function: Fragment,
	pub sums: GroupSlots<Value>,
	input_type: Option<ValueType>,
}

impl SumAccumulator {
	pub fn new(function: Fragment) -> Self {
		Self {
			function,
			sums: GroupSlots::new(),
			input_type: None,
		}
	}
}

macro_rules! sum_arm {
	($self:expr, $column:expr, $groups:expr, $container:expr, $t:ty, $variant:ident) => {{
		let function = $self.function.clone();
		let overflow = || -> RoutineError {
			TypeError::NumberOutOfRange {
				target: ValueType::$variant,
				fragment: function.clone(),
				descriptor: None,
			}
			.into()
		};
		for &(group, ref indices) in $groups.iter() {
			let mut delta: $t = Default::default();
			let mut has_value = false;
			for &i in indices {
				if $column.is_defined(i) {
					if let Some(&val) = $container.get(i) {
						delta = delta.checked_add(<$t>::from(val)).ok_or_else(overflow)?;
						has_value = true;
					}
				}
			}
			if has_value {
				let merged = match $self.sums.remove(group) {
					Some(Value::$variant(prev)) => prev.checked_add(delta).ok_or_else(overflow)?,
					_ => delta,
				};
				$self.sums.insert(group, Value::$variant(merged));
			} else {
				$self.sums.or_insert(group, Value::none());
			}
		}
	}};
}

macro_rules! sub_arm {
	($self:expr, $column:expr, $groups:expr, $container:expr, $t:ty, $variant:ident) => {{
		let function = $self.function.clone();
		let overflow = || -> RoutineError {
			TypeError::NumberOutOfRange {
				target: ValueType::$variant,
				fragment: function.clone(),
				descriptor: None,
			}
			.into()
		};
		for &(group, ref indices) in $groups.iter() {
			let mut delta: $t = Default::default();
			let mut has_value = false;
			for &i in indices {
				if $column.is_defined(i) {
					if let Some(&val) = $container.get(i) {
						delta = delta.checked_add(<$t>::from(val)).ok_or_else(overflow)?;
						has_value = true;
					}
				}
			}
			if has_value && let Some(Value::$variant(prev)) = $self.sums.remove(group) {
				let remaining = prev.checked_sub(delta).ok_or_else(overflow)?;
				$self.sums.insert(group, Value::$variant(remaining));
			}
		}
	}};
}

macro_rules! sum_arm_float {
	($self:expr, $column:expr, $groups:expr, $container:expr, $t:ty, $variant:ident, $ctor:expr) => {
		for &(group, ref indices) in $groups.iter() {
			let mut delta: $t = Default::default();
			let mut has_value = false;
			for &i in indices {
				if $column.is_defined(i) {
					if let Some(&val) = $container.get(i) {
						delta += val;
						has_value = true;
					}
				}
			}
			if has_value {
				let merged = match $self.sums.remove(group) {
					Some(Value::$variant(prev)) => prev.value() + delta,
					_ => delta,
				};
				$self.sums.insert(group, $ctor(merged));
			} else {
				$self.sums.or_insert(group, Value::none());
			}
		}
	};
}

macro_rules! sub_arm_float {
	($self:expr, $column:expr, $groups:expr, $container:expr, $t:ty, $variant:ident, $ctor:expr) => {
		for &(group, ref indices) in $groups.iter() {
			let mut delta: $t = Default::default();
			let mut has_value = false;
			for &i in indices {
				if $column.is_defined(i) {
					if let Some(&val) = $container.get(i) {
						delta += val;
						has_value = true;
					}
				}
			}
			if has_value && let Some(Value::$variant(prev)) = $self.sums.remove(group) {
				$self.sums.insert(group, $ctor(prev.value() - delta));
			}
		}
	};
}

macro_rules! sum_family_arm {
	($self:expr, $column:expr, $groups:expr, $values:expr, $zero:expr, $variant:ident, $target:expr) => {{
		let function = $self.function.clone();
		let target = $target;
		let overflow = || -> RoutineError {
			TypeError::NumberOutOfRange {
				target: target.clone(),
				fragment: function.clone(),
				descriptor: None,
			}
			.into()
		};
		for &(group, ref indices) in $groups.iter() {
			let mut delta = $zero;
			let mut has_value = false;
			for &i in indices {
				if $column.is_defined(i)
					&& let Some(val) = $values.get(i)
				{
					delta = delta.checked_add(val).ok_or_else(overflow)?;
					has_value = true;
				}
			}
			if has_value {
				let merged = match $self.sums.remove(group) {
					Some(Value::$variant(prev)) => prev.checked_add(&delta).ok_or_else(overflow)?,
					_ => delta,
				};
				$self.sums.insert(group, Value::$variant(merged));
			} else {
				$self.sums.or_insert(group, Value::none());
			}
		}
	}};
}

macro_rules! sub_family_arm {
	($self:expr, $column:expr, $groups:expr, $values:expr, $zero:expr, $variant:ident, $target:expr) => {{
		let function = $self.function.clone();
		let target = $target;
		let overflow = || -> RoutineError {
			TypeError::NumberOutOfRange {
				target: target.clone(),
				fragment: function.clone(),
				descriptor: None,
			}
			.into()
		};
		for &(group, ref indices) in $groups.iter() {
			let mut delta = $zero;
			let mut has_value = false;
			for &i in indices {
				if $column.is_defined(i)
					&& let Some(val) = $values.get(i)
				{
					delta = delta.checked_add(val).ok_or_else(overflow)?;
					has_value = true;
				}
			}
			if has_value && let Some(Value::$variant(prev)) = $self.sums.remove(group) {
				let remaining = prev.checked_sub(&delta).ok_or_else(overflow)?;
				$self.sums.insert(group, Value::$variant(remaining));
			}
		}
	}};
}

impl Accumulator for SumAccumulator {
	fn heap_size(&self) -> usize {
		self.sums.heap_size()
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
				sum_arm!(self, column, groups, container.values(), i16, Int16);
				Ok(())
			}
			ViewData::Int16(container) => {
				sum_arm!(self, column, groups, container.values(), i32, Int32);
				Ok(())
			}
			ViewData::Int32(container) => {
				sum_arm!(self, column, groups, container.values(), i64, Int64);
				Ok(())
			}
			ViewData::Int64(container) => {
				sum_arm!(self, column, groups, container.values(), i128, Int128);
				Ok(())
			}
			ViewData::Int128(container) => {
				let values = wides::<i128>(container);
				sum_arm!(self, column, groups, values, i128, Int128);
				Ok(())
			}
			ViewData::Uint8(container) => {
				sum_arm!(self, column, groups, container.values(), u16, Uint16);
				Ok(())
			}
			ViewData::Uint16(container) => {
				sum_arm!(self, column, groups, container.values(), u32, Uint32);
				Ok(())
			}
			ViewData::Uint32(container) => {
				sum_arm!(self, column, groups, container.values(), u64, Uint64);
				Ok(())
			}
			ViewData::Uint64(container) => {
				sum_arm!(self, column, groups, container.values(), u128, Uint128);
				Ok(())
			}
			ViewData::Uint128(container) => {
				let values = wides::<u128>(container);
				sum_arm!(self, column, groups, values, u128, Uint128);
				Ok(())
			}
			ViewData::Float32(container) => {
				sum_arm_float!(self, column, groups, container.values(), f32, Float32, Value::float32);
				Ok(())
			}
			ViewData::Float64(container) => {
				sum_arm_float!(self, column, groups, container.values(), f64, Float64, Value::float64);
				Ok(())
			}
			ViewData::Decimal(container) => {
				let values = decimals(container);
				let target = ValueType::decimal(Precision::MAX, container.scale());
				sum_family_arm!(self, column, groups, values, Decimal::zero(), Decimal, target);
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
		let sums: Vec<(GroupId, Value)> = mem::take(&mut self.sums).into_iter().collect();
		let ty = sum_type(self.input_type.take().unwrap_or(ValueType::Int64), sums.iter().map(|(_, sum)| sum));
		let mut keys = Vec::with_capacity(sums.len());
		let mut data = ColumnBuilder::with_capacity(ty, sums.len());

		for (key, sum) in sums {
			match &sum {
				Value::Float32(value) => {
					finite_f32(&self.function, value.value())?;
				}
				Value::Float64(value) => {
					finite(&self.function, value.value())?;
				}
				_ => {}
			}
			keys.push(key);
			data.push_value(sum);
		}

		Ok((keys, data.finish(self.kind_name())))
	}

	fn kind_name(&self) -> &'static str {
		"math::sum"
	}

	fn retract(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let column = ColumnView::try_from(&args[0])?;
		let (bare, _) = split_nulls(args[0].clone())?;
		let data = ColumnView::try_from(&bare)?;

		if self.input_type.is_none() {
			self.input_type = Some(bare_type(&data));
		}

		match &data.data {
			ViewData::Int8(container) => {
				sub_arm!(self, column, groups, container.values(), i16, Int16);
				Ok(())
			}
			ViewData::Int16(container) => {
				sub_arm!(self, column, groups, container.values(), i32, Int32);
				Ok(())
			}
			ViewData::Int32(container) => {
				sub_arm!(self, column, groups, container.values(), i64, Int64);
				Ok(())
			}
			ViewData::Int64(container) => {
				sub_arm!(self, column, groups, container.values(), i128, Int128);
				Ok(())
			}
			ViewData::Int128(container) => {
				let values = wides::<i128>(container);
				sub_arm!(self, column, groups, values, i128, Int128);
				Ok(())
			}
			ViewData::Uint8(container) => {
				sub_arm!(self, column, groups, container.values(), u16, Uint16);
				Ok(())
			}
			ViewData::Uint16(container) => {
				sub_arm!(self, column, groups, container.values(), u32, Uint32);
				Ok(())
			}
			ViewData::Uint32(container) => {
				sub_arm!(self, column, groups, container.values(), u64, Uint64);
				Ok(())
			}
			ViewData::Uint64(container) => {
				sub_arm!(self, column, groups, container.values(), u128, Uint128);
				Ok(())
			}
			ViewData::Uint128(container) => {
				let values = wides::<u128>(container);
				sub_arm!(self, column, groups, values, u128, Uint128);
				Ok(())
			}
			ViewData::Float32(container) => {
				sub_arm_float!(self, column, groups, container.values(), f32, Float32, Value::float32);
				Ok(())
			}
			ViewData::Float64(container) => {
				sub_arm_float!(self, column, groups, container.values(), f64, Float64, Value::float64);
				Ok(())
			}
			ViewData::Decimal(container) => {
				let values = decimals(container);
				let target = ValueType::decimal(Precision::MAX, container.scale());
				sub_family_arm!(self, column, groups, values, Decimal::zero(), Decimal, target);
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
}
