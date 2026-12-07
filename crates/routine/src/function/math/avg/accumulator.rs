// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_core::{
	metrics::heap::HeapSize,
	value::column::{
		builder::ColumnBuilder,
		factory::{float32_with_bitvec, float64_with_bitvec},
		nulls::split_nulls,
		view::group_by::{GroupId, GroupRows, GroupSlots},
	},
};
use reifydb_routine_abi::{Accumulator, error::RoutineError};
use reifydb_value::{
	fragment::Fragment,
	value::{
		column_view::{ColumnView, ViewData},
		container::{decimal_array::decimals, wide_int_array::wides},
		decimal::Decimal,
		value_type::{ValueType, input_types::InputTypes},
	},
};

use crate::function::{
	math::avg::{average, average_column, avg_decimal_type, avg_overflow},
	support::{
		coerce::bare_type,
		numeric::{finite, finite_f32},
	},
};

macro_rules! acc_int_arm {
	($sums:expr, $counts:expr, $column:expr, $groups:expr, $container:expr, $overflow:expr) => {
		for &(group, ref indices) in $groups.iter() {
			let mut delta = Decimal::zero();
			let mut count = 0u64;
			for &i in indices {
				if $column.is_defined(i)
					&& let Some(val) = $container.get(i)
				{
					delta = delta.checked_add(&Decimal::from(val.clone())).ok_or_else($overflow)?;
					count += 1;
				}
			}
			if count > 0 {
				let merged = match $sums.remove(group) {
					Some(prev) => prev.checked_add(&delta).ok_or_else($overflow)?,
					None => delta,
				};
				$sums.insert(group, merged);
				*$counts.or_insert(group, 0) += count;
			} else {
				$sums.or_insert(group, Decimal::zero());
				$counts.or_insert(group, 0);
			}
		}
	};
}

pub(crate) struct AvgAccumulator {
	function: Fragment,
	state: AvgState,
	counts: GroupSlots<u64>,
	input_type: Option<ValueType>,
}

enum AvgState {
	Unset,
	Int(GroupSlots<Decimal>),
	Float32(GroupSlots<f32>),
	Float64(GroupSlots<f64>),
	Decimal(GroupSlots<Decimal>),
}

impl AvgAccumulator {
	pub fn new(function: Fragment) -> Self {
		Self {
			function,
			state: AvgState::Unset,
			counts: GroupSlots::new(),
			input_type: None,
		}
	}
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

	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let column = ColumnView::try_from(&args[0])?;
		let (bare, _) = split_nulls(args[0].clone())?;
		let data = ColumnView::try_from(&bare)?;
		let input_type = bare_type(&data);

		if self.input_type.is_none() {
			self.input_type = Some(input_type.clone());
			self.state = match input_type {
				ValueType::Float32 => AvgState::Float32(GroupSlots::new()),
				ValueType::Float64 => AvgState::Float64(GroupSlots::new()),
				ValueType::Decimal {
					..
				} => AvgState::Decimal(GroupSlots::new()),
				_ => AvgState::Int(GroupSlots::new()),
			};
		}

		let input_scale = self.input_type.as_ref().and_then(ValueType::scale).map_or(0, |scale| scale.value());
		let function = self.function.clone();
		let overflow = || avg_overflow(&function, input_scale);

		match (&mut self.state, &data.data) {
			(AvgState::Int(sums), ViewData::Int8(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Int16(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Int32(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Int64(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Int128(container)) => {
				let values = wides::<i128>(container);
				acc_int_arm!(sums, self.counts, column, groups, values, overflow);
			}
			(AvgState::Int(sums), ViewData::Uint8(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Uint16(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Uint32(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Uint64(container)) => {
				acc_int_arm!(sums, self.counts, column, groups, container.values(), overflow);
			}
			(AvgState::Int(sums), ViewData::Uint128(container)) => {
				let values = wides::<u128>(container);
				acc_int_arm!(sums, self.counts, column, groups, values, overflow);
			}
			(AvgState::Decimal(sums), ViewData::Decimal(container)) => {
				let values = decimals(container);
				acc_int_arm!(sums, self.counts, column, groups, values, overflow);
			}
			(AvgState::Float32(sums), ViewData::Float32(container)) => {
				for &(group, ref indices) in groups.iter() {
					let mut delta = 0.0f32;
					let mut count = 0u64;
					for &i in indices {
						if column.is_defined(i)
							&& let Some(&val) = container.values().get(i)
						{
							delta += val;
							count += 1;
						}
					}
					if count > 0 {
						let merged = sums.remove(group).unwrap_or(0.0) + delta;
						sums.insert(group, merged);
						*self.counts.or_insert(group, 0) += count;
					} else {
						sums.or_insert(group, 0.0);
						self.counts.or_insert(group, 0);
					}
				}
			}
			(AvgState::Float64(sums), ViewData::Float64(container)) => {
				for &(group, ref indices) in groups.iter() {
					let mut delta = 0.0f64;
					let mut count = 0u64;
					for &i in indices {
						if column.is_defined(i)
							&& let Some(&val) = container.values().get(i)
						{
							delta += val;
							count += 1;
						}
					}
					if count > 0 {
						let merged = sums.remove(group).unwrap_or(0.0) + delta;
						sums.insert(group, merged);
						*self.counts.or_insert(group, 0) += count;
					} else {
						sums.or_insert(group, 0.0);
						self.counts.or_insert(group, 0);
					}
				}
			}
			(_, _) => {
				return Err(RoutineError::FunctionInvalidArgumentType {
					function: self.function.clone(),
					argument_index: 0,
					expected: InputTypes::numeric().expected_at(0).to_vec(),
					actual: data.get_type(),
				});
			}
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let state = mem::replace(&mut self.state, AvgState::Unset);
		let counts = mem::take(&mut self.counts);
		let input_scale = self.input_type.as_ref().and_then(ValueType::scale).map_or(0, |scale| scale.value());

		match state {
			AvgState::Unset => Ok((
				Vec::new(),
				ColumnBuilder::with_capacity(avg_decimal_type(0), 0).finish(self.kind_name()),
			)),
			AvgState::Int(sums) | AvgState::Decimal(sums) => {
				let mut keys = Vec::with_capacity(sums.len());
				let mut out = Vec::with_capacity(sums.len());
				let mut valids = Vec::with_capacity(sums.len());
				for (key, sum) in sums {
					let count = counts.get(key).copied().unwrap_or(0);
					keys.push(key);
					if count > 0 {
						out.push(average(&self.function, &sum, count, input_scale)?);
						valids.push(true);
					} else {
						out.push(Decimal::zero());
						valids.push(false);
					}
				}
				Ok((keys, average_column(self.kind_name(), input_scale, out, valids)))
			}
			AvgState::Float32(sums) => {
				let mut keys = Vec::with_capacity(sums.len());
				let mut out = Vec::with_capacity(sums.len());
				let mut valids = Vec::with_capacity(sums.len());
				for (key, sum) in sums {
					let count = counts.get(key).copied().unwrap_or(0);
					keys.push(key);
					if count > 0 {
						out.push(finite_f32(&self.function, sum / count as f32)?);
						valids.push(true);
					} else {
						out.push(0.0);
						valids.push(false);
					}
				}
				Ok((keys, float32_with_bitvec(self.kind_name(), out, valids)))
			}
			AvgState::Float64(sums) => {
				let mut keys = Vec::with_capacity(sums.len());
				let mut out = Vec::with_capacity(sums.len());
				let mut valids = Vec::with_capacity(sums.len());
				for (key, sum) in sums {
					let count = counts.get(key).copied().unwrap_or(0);
					keys.push(key);
					if count > 0 {
						out.push(finite(&self.function, sum / count as f64)?);
						valids.push(true);
					} else {
						out.push(0.0);
						valids.push(false);
					}
				}
				Ok((keys, float64_with_bitvec(self.kind_name(), out, valids)))
			}
		}
	}

	fn kind_name(&self) -> &'static str {
		"math::avg"
	}
}
