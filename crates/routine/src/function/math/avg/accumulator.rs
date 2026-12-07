// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_core::{
	metrics::heap::HeapSize,
	value::column::view::group_by::{GroupId, GroupSlots},
};
use reifydb_routine_abi::{Accumulator, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, decimal::Decimal, value_type::ValueType},
};

use crate::function::{
	math::{
		avg::{average, avg_decimal_type, avg_overflow, whole},
		sum::value::{declared_input_type, first_input_type, not_numeric, optional_if_none, stored},
	},
	support::numeric::{finite, finite_f32},
};

pub(crate) struct AvgAccumulator {
	function: Fragment,
	state: AvgState,
	counts: GroupSlots<u64>,
	input_type: Option<ValueType>,
	declared: Option<ValueType>,
}

enum AvgState {
	Unset,
	Int(GroupSlots<Decimal>),
	Float32(GroupSlots<f32>),
	Float64(GroupSlots<f64>),
	Decimal(GroupSlots<Decimal>),
}

impl AvgAccumulator {
	pub fn new(function: Fragment, declared: Option<ValueType>) -> Self {
		Self {
			function,
			state: AvgState::Unset,
			counts: GroupSlots::new(),
			input_type: None,
			declared,
		}
	}

	fn start(&mut self, input_type: ValueType) {
		self.state = match input_type {
			ValueType::Float32 => AvgState::Float32(GroupSlots::new()),
			ValueType::Float64 => AvgState::Float64(GroupSlots::new()),
			ValueType::Decimal {
				..
			} => AvgState::Decimal(GroupSlots::new()),
			_ => AvgState::Int(GroupSlots::new()),
		};
		self.input_type = Some(input_type);
	}
}

fn add(
	sums: &mut GroupSlots<Decimal>,
	counts: &mut GroupSlots<u64>,
	gid: GroupId,
	value: Decimal,
	overflow: impl Fn() -> RoutineError,
) -> Result<(), RoutineError> {
	let merged = match sums.remove(gid) {
		Some(prev) => prev.checked_add(&value).ok_or_else(overflow)?,
		None => value,
	};
	sums.insert(gid, merged);
	*counts.or_insert(gid, 0) += 1;
	Ok(())
}

fn is_whole(value_type: &ValueType) -> bool {
	value_type.is_number()
		&& !matches!(value_type, ValueType::Float32 | ValueType::Float64 | ValueType::Decimal { .. })
}

impl Accumulator for AvgAccumulator {
	fn heap_size(&self) -> usize {
		let state = match &self.state {
			AvgState::Unset => 0,
			AvgState::Int(sums) | AvgState::Decimal(sums) => sums.heap_size(),
			AvgState::Float32(sums) => sums.heap_size(),
			AvgState::Float64(sums) => sums.heap_size(),
		};
		state + self.counts.heap_size()
	}

	fn update(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let value = &args[0];

		if self.input_type.is_none() {
			self.start(first_input_type(self.declared.as_ref(), value));
		}

		let input_scale = self.input_type.as_ref().and_then(ValueType::scale).map_or(0, |scale| scale.value());
		let function = self.function.clone();
		let overflow = || avg_overflow(&function, input_scale);

		match (&mut self.state, value) {
			(
				AvgState::Int(sums),
				Value::None {
					inner,
				},
			) if is_whole(inner) => {
				sums.or_insert(gid, Decimal::zero());
				self.counts.or_insert(gid, 0);
			}
			(
				AvgState::Decimal(sums),
				Value::None {
					inner: ValueType::Decimal {
						..
					},
				},
			) => {
				sums.or_insert(gid, Decimal::zero());
				self.counts.or_insert(gid, 0);
			}
			(
				AvgState::Float32(sums),
				Value::None {
					inner: ValueType::Float32,
				},
			) => {
				sums.or_insert(gid, 0.0);
				self.counts.or_insert(gid, 0);
			}
			(
				AvgState::Float64(sums),
				Value::None {
					inner: ValueType::Float64,
				},
			) => {
				sums.or_insert(gid, 0.0);
				self.counts.or_insert(gid, 0);
			}
			(AvgState::Decimal(sums), Value::Decimal(v)) => {
				add(sums, &mut self.counts, gid, v.clone(), overflow)?;
			}
			(AvgState::Float32(sums), Value::Float32(v)) => {
				let merged = sums.remove(gid).unwrap_or(0.0) + v.value();
				sums.insert(gid, merged);
				*self.counts.or_insert(gid, 0) += 1;
			}
			(AvgState::Float64(sums), Value::Float64(v)) => {
				let merged = sums.remove(gid).unwrap_or(0.0) + v.value();
				sums.insert(gid, merged);
				*self.counts.or_insert(gid, 0) += 1;
			}
			(AvgState::Int(sums), other) => match whole(other) {
				Some(v) => add(sums, &mut self.counts, gid, v, overflow)?,
				None => return Err(not_numeric(&self.function, 0, other, self.declared.as_ref())),
			},
			(_, other) => return Err(not_numeric(&self.function, 0, other, self.declared.as_ref())),
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		if let (None, Some(declared)) = (&self.input_type, declared_input_type(&mut self.declared)) {
			self.start(declared);
		}
		let state = mem::replace(&mut self.state, AvgState::Unset);
		let counts = mem::take(&mut self.counts);
		let input_scale = self.input_type.as_ref().and_then(ValueType::scale).map_or(0, |scale| scale.value());

		match state {
			AvgState::Unset => Ok((avg_decimal_type(0), Vec::new())),
			AvgState::Int(sums) | AvgState::Decimal(sums) => {
				let mut averages = Vec::with_capacity(sums.len());
				for (key, sum) in sums {
					let count = counts.get(key).copied().unwrap_or(0);
					let average = match count > 0 {
						true => Some(average(&self.function, &sum, count, input_scale)?),
						false => None,
					};
					averages.push((key, average));
				}
				let scale = averages
					.iter()
					.filter_map(|(_, average)| average.as_ref().map(Decimal::scale))
					.fold(input_scale, u8::max);
				let ty = avg_decimal_type(scale);
				let scale = ty.scale().map_or(scale, |scale| scale.value());
				let values: Vec<(GroupId, Value)> = averages
					.into_iter()
					.map(|(key, average)| match average {
						Some(average) => (key, Value::Decimal(stored(scale, average))),
						None => (key, Value::none_of(ty.clone())),
					})
					.collect();
				Ok((optional_if_none(ty, &values), values))
			}
			AvgState::Float32(sums) => {
				let mut values = Vec::with_capacity(sums.len());
				for (key, sum) in sums {
					let count = counts.get(key).copied().unwrap_or(0);
					let value = match count > 0 {
						true => Value::float32(finite_f32(&self.function, sum / count as f32)?),
						false => Value::none_of(ValueType::Float32),
					};
					values.push((key, value));
				}
				Ok((optional_if_none(ValueType::Float32, &values), values))
			}
			AvgState::Float64(sums) => {
				let mut values = Vec::with_capacity(sums.len());
				for (key, sum) in sums {
					let count = counts.get(key).copied().unwrap_or(0);
					let value = match count > 0 {
						true => Value::float64(finite(&self.function, sum / count as f64)?),
						false => Value::none_of(ValueType::Float64),
					};
					values.push((key, value));
				}
				Ok((optional_if_none(ValueType::Float64, &values), values))
			}
		}
	}
}
