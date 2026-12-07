// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_core::{
	metrics::heap::HeapSize,
	value::column::view::group_by::{GroupId, GroupSlots},
};
use reifydb_routine_abi::{Accumulator, error::RoutineError};
use reifydb_value::{
	error::TypeError,
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		value_type::ValueType,
	},
};

use crate::function::{
	math::sum::{
		sum_type,
		value::{declared_input_type, first_input_type, fitted, not_numeric, optional_if_none},
	},
	support::numeric::{finite, finite_f32},
};

pub(crate) struct SumAccumulator {
	function: Fragment,
	pub sums: GroupSlots<Value>,
	input_type: Option<ValueType>,
	declared: Option<ValueType>,
}

impl SumAccumulator {
	pub fn new(function: Fragment, declared: Option<ValueType>) -> Self {
		Self {
			function,
			sums: GroupSlots::new(),
			input_type: None,
			declared,
		}
	}
}

macro_rules! add_arm {
	($self:expr, $gid:expr, $value:expr, $t:ty, $variant:ident) => {{
		let value = <$t>::from(*$value);
		let sum = match $self.sums.remove($gid) {
			Some(Value::$variant(prev)) => prev.checked_add(value).ok_or_else(|| -> RoutineError {
				TypeError::NumberOutOfRange {
					target: ValueType::$variant,
					fragment: $self.function.clone(),
					descriptor: None,
				}
				.into()
			})?,
			_ => value,
		};
		$self.sums.insert($gid, Value::$variant(sum));
	}};
}

impl Accumulator for SumAccumulator {
	fn heap_size(&self) -> usize {
		self.sums.heap_size()
	}

	fn update(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let value = &args[0];
		if self.input_type.is_none() {
			self.input_type = Some(first_input_type(self.declared.as_ref(), value));
		}

		match value {
			Value::None {
				inner,
			} if inner.is_number() => {
				self.sums.or_insert(gid, Value::none());
			}
			Value::Int8(v) => add_arm!(self, gid, v, i16, Int16),
			Value::Int16(v) => add_arm!(self, gid, v, i32, Int32),
			Value::Int32(v) => add_arm!(self, gid, v, i64, Int64),
			Value::Int64(v) => add_arm!(self, gid, v, i128, Int128),
			Value::Int128(v) => add_arm!(self, gid, v, i128, Int128),
			Value::Uint8(v) => add_arm!(self, gid, v, u16, Uint16),
			Value::Uint16(v) => add_arm!(self, gid, v, u32, Uint32),
			Value::Uint32(v) => add_arm!(self, gid, v, u64, Uint64),
			Value::Uint64(v) => add_arm!(self, gid, v, u128, Uint128),
			Value::Uint128(v) => add_arm!(self, gid, v, u128, Uint128),
			Value::Float32(v) => {
				let sum = match self.sums.remove(gid) {
					Some(Value::Float32(prev)) => prev.value() + v.value(),
					_ => v.value(),
				};
				self.sums.insert(gid, Value::float32(sum));
			}
			Value::Float64(v) => {
				let sum = match self.sums.remove(gid) {
					Some(Value::Float64(prev)) => prev.value() + v.value(),
					_ => v.value(),
				};
				self.sums.insert(gid, Value::float64(sum));
			}
			Value::Decimal(v) => {
				let sum = match self.sums.remove(gid) {
					Some(Value::Decimal(prev)) => {
						prev.checked_add(v).ok_or_else(|| -> RoutineError {
							TypeError::NumberOutOfRange {
								target: ValueType::decimal(
									Precision::MAX,
									Scale::new(v.scale()),
								),
								fragment: self.function.clone(),
								descriptor: None,
							}
							.into()
						})?
					}
					_ => v.clone(),
				};
				self.sums.insert(gid, Value::Decimal(sum));
			}
			other => return Err(not_numeric(&self.function, 0, other, self.declared.as_ref())),
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		let sums: Vec<(GroupId, Value)> = mem::take(&mut self.sums).into_iter().collect();
		let input = self
			.input_type
			.take()
			.or_else(|| declared_input_type(&mut self.declared))
			.unwrap_or(ValueType::Int64);
		let ty = sum_type(input, sums.iter().map(|(_, sum)| sum));
		let mut values = Vec::with_capacity(sums.len());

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
			values.push((key, fitted(&ty, sum)));
		}

		Ok((optional_if_none(ty, &values), values))
	}
}
