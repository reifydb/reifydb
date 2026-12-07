// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use arrow_array::{Array, ArrayRef};
use arrow_schema::FieldRef;
use reifydb_core::{
	metrics::heap::HeapSize,
	value::column::{
		builder::ColumnBuilder,
		factory::int64,
		view::group_by::{GroupId, GroupRows, GroupSlots},
	},
};
use reifydb_routine_abi::{
	Accumulator, AggregateFunctionCapability, Arity, Function, FunctionKind, LiteralArgument, Routine, RoutineInfo,
	broadcast::{is_constant, row_of},
	context::FunctionContext,
	error::RoutineError,
};
use reifydb_value::value::{
	Value,
	column_view::{ColumnView, ViewData},
	value_type::ValueType,
};

pub struct Count {
	info: RoutineInfo,
}

impl Default for Count {
	fn default() -> Self {
		Self::new()
	}
}

impl Count {
	pub fn new() -> Self {
		Self {
			info: RoutineInfo::new("math::count"),
		}
	}
}

impl<'a> Routine<FunctionContext<'a>> for Count {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, _input_types: &[ValueType]) -> ValueType {
		ValueType::Int64
	}

	fn propagates_options(&self) -> bool {
		false
	}

	fn execute(
		&self,
		ctx: &mut FunctionContext<'a>,
		args: &[(FieldRef, ArrayRef)],
	) -> Result<(FieldRef, ArrayRef), RoutineError> {
		let row_count = ctx.row_count;
		let mut counts = vec![0i64; row_count];

		for (_, data) in args.iter() {
			match data.logical_nulls() {
				None => {
					let bound = if is_constant(data.len(), row_count) {
						row_count
					} else {
						data.len().min(row_count)
					};
					for count in counts.iter_mut().take(bound) {
						*count += 1;
					}
				}
				Some(nulls) => {
					let len = data.len().min(nulls.len());
					let bound = if is_constant(len, row_count) {
						row_count
					} else {
						len.min(row_count)
					};
					for (i, count) in counts.iter_mut().enumerate().take(bound) {
						if nulls.is_valid(row_of(len, i)) {
							*count += 1;
						}
					}
				}
			}
		}

		Ok(int64(ctx.fragment.text(), counts))
	}

	fn execute_value(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		let count = args.iter().filter(|value| !matches!(value, Value::None { .. })).count();
		Ok(Value::Int64(count as i64))
	}
}

impl Function for Count {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar, FunctionKind::Aggregate]
	}

	fn arity(&self) -> Arity {
		Arity::Any
	}

	fn accumulator(
		&self,
		_ctx: &mut FunctionContext<'_>,
		_literals: &[LiteralArgument],
	) -> Result<Option<Box<dyn Accumulator>>, RoutineError> {
		Ok(Some(Box::new(CountAccumulator::new())))
	}

	fn aggregate_capabilities(&self) -> &[AggregateFunctionCapability] {
		&[AggregateFunctionCapability::Retractable]
	}
}

struct CountAccumulator {
	pub counts: GroupSlots<i64>,
}

impl CountAccumulator {
	pub fn new() -> Self {
		Self {
			counts: GroupSlots::new(),
		}
	}
}

impl Accumulator for CountAccumulator {
	fn heap_size(&self) -> usize {
		self.counts.heap_size()
	}

	fn update(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let (field, _) = &args[0];
		let column = ColumnView::try_from(&args[0])?;

		let is_count_star = field.name() == "dummy" && matches!(column.data, ViewData::Int32(_));

		if is_count_star {
			for &(group, ref indices) in groups.iter() {
				let count = indices.len() as i64;
				*self.counts.or_insert(group, 0) += count;
			}
		} else {
			for &(group, ref indices) in groups.iter() {
				let count = indices.iter().filter(|&i| column.is_defined(*i)).count() as i64;
				*self.counts.or_insert(group, 0) += count;
			}
		}
		Ok(())
	}

	fn finalize(&mut self) -> Result<(Vec<GroupId>, (FieldRef, ArrayRef)), RoutineError> {
		let mut keys = Vec::with_capacity(self.counts.len());
		let mut data = ColumnBuilder::with_capacity(ValueType::Int64, self.counts.len());

		for (key, count) in mem::take(&mut self.counts) {
			keys.push(key);
			data.push_value(Value::Int64(count));
		}

		Ok((keys, data.finish(self.kind_name())))
	}

	fn kind_name(&self) -> &'static str {
		"math::count"
	}

	fn update_value(&mut self, gid: GroupId, args: &[Value]) -> Result<(), RoutineError> {
		let count = self.counts.or_insert(gid, 0);
		if !matches!(args[0], Value::None { .. }) {
			*count += 1;
		}
		Ok(())
	}

	fn finalize_value(&mut self) -> Result<(ValueType, Vec<(GroupId, Value)>), RoutineError> {
		let counts = mem::take(&mut self.counts)
			.into_iter()
			.map(|(key, count)| (key, Value::Int64(count)))
			.collect();
		Ok((ValueType::Int64, counts))
	}

	fn retract(&mut self, args: &[(FieldRef, ArrayRef)], groups: &GroupRows) -> Result<(), RoutineError> {
		let (field, _) = &args[0];
		let column = ColumnView::try_from(&args[0])?;

		let is_count_star = field.name() == "dummy" && matches!(column.data, ViewData::Int32(_));

		if is_count_star {
			for &(group, ref indices) in groups.iter() {
				let count = indices.len() as i64;
				let entry = self.counts.or_insert(group, 0);
				*entry = entry.saturating_sub(count);
			}
		} else {
			for &(group, ref indices) in groups.iter() {
				let count = indices.iter().filter(|&i| column.is_defined(*i)).count() as i64;
				let entry = self.counts.or_insert(group, 0);
				*entry = entry.saturating_sub(count);
			}
		}
		Ok(())
	}
}
