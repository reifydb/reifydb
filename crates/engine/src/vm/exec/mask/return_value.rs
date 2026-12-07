// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use arrow_buffer::BooleanBuffer;
use reifydb_core::value::{
	batch::batch,
	column::{cast::cast_column_data, factory::rename},
};
use reifydb_evaluate::{expression::branch::BranchLayout, stack::Variable};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		column_view::ColumnView, constraint::TypeConstraint, system_columns::user_columns,
		value_type::ValueType,
	},
};

use crate::vm::{
	exec::{
		call::return_column::cast_to_declared_return_type,
		mask::merge::{named_types, scatter_merge_variables, variable_to_columns},
	},
	stack::ControlFlow,
	vm::Vm,
};

impl<'a> Vm<'a> {
	pub(crate) fn align_types(
		&self,
		left: &RecordBatch,
		right: &RecordBatch,
		statement: &StatementContext,
	) -> Result<(RecordBatch, RecordBatch), ValueError> {
		let ctx = self.eval_ctx(statement);
		let mut aligned_left = Vec::with_capacity(left.num_columns());
		let mut aligned_right = Vec::with_capacity(right.num_columns());

		for ((left_field, left_array), (right_field, right_array)) in
			user_columns(left).zip(user_columns(right))
		{
			let left_data = ColumnView::try_from((left_array, left_field.as_ref()))?;
			let right_data = ColumnView::try_from((right_array, right_field.as_ref()))?;
			let target = ValueType::super_type_of([left_data.get_type(), right_data.get_type()]);
			let name = Fragment::internal(left_field.name());

			let left_cast = if left_data.get_type() == target {
				(left_field.clone(), left_array.clone())
			} else {
				cast_column_data(&ctx, &left_data, target.clone(), name.clone())?
			};
			let right_cast = if right_data.get_type() == target {
				(right_field.clone(), right_array.clone())
			} else {
				cast_column_data(&ctx, &right_data, target.clone(), name.clone())?
			};

			aligned_left.push(left_cast);
			aligned_right.push(right_cast);
		}

		Ok((batch(aligned_left)?, batch(aligned_right)?))
	}

	fn cast_to_declared(
		&self,
		left: &RecordBatch,
		right: &RecordBatch,
		declared: &TypeConstraint,
		statement: &StatementContext,
	) -> Result<(RecordBatch, RecordBatch), ValueError> {
		let ctx = self.eval_ctx(statement);
		let fragment = self.udf_call.fragment.clone();
		let target = declared.get_type();
		let cast = |columns: &RecordBatch| -> Result<RecordBatch, ValueError> {
			let mut out = Vec::with_capacity(columns.num_columns());
			for (field, array) in user_columns(columns) {
				let data = ColumnView::try_from((array, field.as_ref()))?;
				let casted = if data.get_type().inner_type() == &target {
					(field.clone(), array.clone())
				} else {
					rename(
						cast_to_declared_return_type(
							&ctx,
							&data,
							declared,
							fragment.text(),
							&fragment,
						)?,
						field.name(),
					)
				};
				out.push(casted);
			}
			batch(out)
		};
		Ok((cast(left)?, cast(right)?))
	}

	pub(crate) fn fill_none_columns(
		&self,
		returning: &RecordBatch,
		pending: &RecordBatch,
		statement: &StatementContext,
	) -> Result<(RecordBatch, RecordBatch), ValueError> {
		let ctx = self.eval_ctx(statement);
		let mut filled_returning = Vec::with_capacity(returning.num_columns());
		let mut filled_pending = Vec::with_capacity(pending.num_columns());

		for ((returning_field, returning_array), (pending_field, pending_array)) in
			user_columns(returning).zip(user_columns(pending))
		{
			let returning_data = ColumnView::try_from((returning_array, returning_field.as_ref()))?;
			let pending_data = ColumnView::try_from((pending_array, pending_field.as_ref()))?;
			let returning_type = returning_data.get_type().inner_type().clone();
			let pending_type = pending_data.get_type().inner_type().clone();
			let name = Fragment::internal(returning_field.name());
			let returning_pair = (returning_field.clone(), returning_array.clone());
			let pending_pair = (pending_field.clone(), pending_array.clone());

			let (returning_filled, pending_filled) = match (returning_type, pending_type) {
				(ValueType::Any, pending_type) if pending_type != ValueType::Any => (
					cast_column_data(&ctx, &returning_data, pending_type, name.clone())?,
					pending_pair,
				),
				(returning_type, ValueType::Any) if returning_type != ValueType::Any => (
					returning_pair,
					cast_column_data(&ctx, &pending_data, returning_type, name.clone())?,
				),
				_ => (returning_pair, pending_pair),
			};

			filled_returning.push(returning_filled);
			filled_pending.push(pending_filled);
		}

		Ok((batch(filled_returning)?, batch(filled_pending)?))
	}

	pub(crate) fn exec_return_value_masked(
		&mut self,
		columns: RecordBatch,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let write_mask = self.effective_mask();

		let already_returned =
			self.returned_mask.clone().unwrap_or_else(|| BooleanBuffer::new_unset(self.batch_size));

		let merged = match self.pending_return.take() {
			Some(pending) => {
				let pending = variable_to_columns(&pending)?;
				let (returning, pending) = if let Some(declared) = self.udf_call.return_type.clone() {
					self.cast_to_declared(&columns, &pending, &declared, statement)?
				} else {
					let name = self.udf_call.fragment.text();
					BranchLayout::new(named_types(&pending, name)?)
						.admit(named_types(&columns, name)?, &self.udf_call.fragment)?;
					self.fill_none_columns(&columns, &pending, statement)?
				};
				scatter_merge_variables(
					&Variable::columns(returning),
					&Variable::columns(pending),
					&write_mask,
					&already_returned,
					self.batch_size,
				)?
			}
			None => {
				let returning = Variable::columns(columns);
				scatter_merge_variables(
					&returning,
					&returning,
					&write_mask,
					&already_returned,
					self.batch_size,
				)?
			}
		};

		for loop_state in self.loop_mask_stack.iter_mut() {
			loop_state.active_mask = &loop_state.active_mask & &!&write_mask;
		}

		let returned = &already_returned | &write_mask;
		let all_returned = !returned.has_false();

		self.returned_mask = Some(returned);
		self.pending_return = Some(merged);

		if all_returned {
			self.finalize_masked_return()?;
		}

		Ok(())
	}

	pub(crate) fn finalize_masked_return(&mut self) -> Result<(), ValueError> {
		let Some(pending) = self.pending_return.take() else {
			return Ok(());
		};

		self.returned_mask = None;
		self.control_flow = ControlFlow::Return(Some(variable_to_columns(&pending)?));
		Ok(())
	}
}
