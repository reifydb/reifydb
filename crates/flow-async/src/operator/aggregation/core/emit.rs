// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{iter::repeat_n, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::FieldRef;
use reifydb_core::{
	interface::change::Diff,
	value::batch::{batch, batch_with, empty_batch, mark_field},
};
use reifydb_evaluate::{expression::context::EvalContext, tree::ResolvedExpr};
use reifydb_flow::aggregate::synthetic_aggregate_column_name;
use reifydb_runtime::context::statement::StatementContext;
#[cfg(reifydb_assertions)]
use reifydb_value::value::column_view::ColumnView;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		container::temporal_array::datetime_array,
		datetime::DateTime,
		system_columns::{SystemColumn, system_field},
		value_type::{ValueType, field::from_field},
	},
};

use crate::operator::aggregation::core::{Aggregation, EmitRow, optional_named, row_types, type_groups, typed_column};

impl Aggregation {
	pub fn emit_diffs(
		&mut self,
		inserts: Vec<EmitRow>,
		updates: Vec<(EmitRow, EmitRow)>,
		removes: Vec<EmitRow>,
		ts: DateTime,
	) -> Result<Vec<Diff>, ValueError> {
		self.statement = StatementContext {
			time: ts,
		};
		let inserts: Vec<EmitRow> = inserts.into_iter().map(|row| self.patched(row)).collect();
		let updates: Vec<(EmitRow, EmitRow)> =
			updates.into_iter().map(|(pre, post)| (self.patched(pre), self.patched(post))).collect();
		let removes: Vec<EmitRow> = removes.into_iter().map(|row| self.patched(row)).collect();
		let mut diffs = Vec::new();
		for members in self.row_groups(inserts.len(), || inserts.iter().map(row_types).collect()) {
			let rows: Vec<&EmitRow> = members.iter().map(|&index| &inserts[index]).collect();
			diffs.push(Diff::insert(self.emit_batch(&rows, ts)?));
		}
		let signatures = || {
			updates.iter()
				.map(|(pre, post)| row_types(pre).into_iter().chain(row_types(post)).collect())
				.collect()
		};
		for members in self.row_groups(updates.len(), signatures) {
			let pres: Vec<&EmitRow> = members.iter().map(|&index| &updates[index].0).collect();
			let posts: Vec<&EmitRow> = members.iter().map(|&index| &updates[index].1).collect();
			diffs.push(Diff::update(self.emit_batch(&pres, ts)?, self.emit_batch(&posts, ts)?));
		}
		for members in self.row_groups(removes.len(), || removes.iter().map(row_types).collect()) {
			let rows: Vec<&EmitRow> = members.iter().map(|&index| &removes[index]).collect();
			diffs.push(Diff::remove(self.emit_batch(&rows, ts)?));
		}
		Ok(diffs)
	}

	fn row_groups(
		&self,
		count: usize,
		signatures: impl FnOnce() -> Vec<Vec<Option<ValueType>>>,
	) -> Vec<Vec<usize>> {
		match (self.all_declared, count) {
			(_, 0) => Vec::new(),
			(true, _) => vec![(0..count).collect()],
			(false, _) => type_groups(signatures()),
		}
	}

	fn patched(&self, mut row: EmitRow) -> EmitRow {
		if let Some(span) = row.span
			&& let Some(patched) = self.span_slot_values(&row.slot_values, span)
		{
			row.slot_values = patched;
		}
		row
	}

	fn emit_batch(&mut self, rows: &[&EmitRow], ts: DateTime) -> Result<RecordBatch, ValueError> {
		let count = rows.len();
		let slot_count = rows.first().map_or(0, |row| row.slot_values.len());
		let slot_columns = (0..slot_count)
			.map(|slot| {
				typed_column(
					&synthetic_aggregate_column_name(slot),
					self.slot_types.get(slot).cloned().flatten(),
					rows.iter().map(|row| &row.slot_values[slot]),
				)
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let outputs = self.output_columns(slot_columns, count)?;
		let mut columns: Vec<(FieldRef, ArrayRef)> =
			Vec::with_capacity(self.group_names.len() + outputs.len() + 4);
		for (index, name) in self.group_names.iter().enumerate() {
			let field_type = from_field(self.output_schema.field(index))?;
			let declared = field_type
				.value_type
				.filter(|value_type| !matches!(value_type.inner_type(), ValueType::Any));
			let (field, array) =
				typed_column(name, declared, rows.iter().map(|row| &row.group_values[index]))?;
			let field = match field_type.sumtype {
				Some(id) => mark_field(&field, id)?,
				None => field,
			};
			columns.push((field, array));
		}
		for ((field, array), name) in outputs.into_iter().zip(&self.aggregate_output_names) {
			columns.push(optional_named(name, &field, array)?);
		}
		let system = |column: SystemColumn, array: ArrayRef| {
			(system_field(column, array.logical_null_count() > 0), array)
		};
		let stamps: ArrayRef = Arc::new(datetime_array(repeat_n(ts, count)));
		columns.push(system(
			SystemColumn::RowNumbers,
			Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.row_number.0))),
		));
		columns.push(system(SystemColumn::CreatedAt, stamps.clone()));
		columns.push(system(SystemColumn::UpdatedAt, stamps));
		columns.push(system(
			SystemColumn::Time,
			Arc::new(datetime_array(
				rows.iter().map(|row| {
					row.time.unwrap_or_else(|| row.span.map_or(ts, |span| span.start.0))
				}),
			)),
		));
		let out = match &self.emit_schema {
			Some(schema) => batch_with(schema, columns, count)?,
			None => batch(columns)?,
		};
		self.emit_schema = Some(out.schema());
		Ok(out)
	}

	fn output_columns(
		&self,
		slot_columns: Vec<(FieldRef, ArrayRef)>,
		count: usize,
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		if self.lowered_outputs.is_empty() {
			return Ok(slot_columns);
		}
		let Some(bare) = &self.bare_outputs else {
			return self.evaluated_columns(&slot_columns, count);
		};
		let out: Vec<(FieldRef, ArrayRef)> = bare.iter().map(|&slot| slot_columns[slot].clone()).collect();
		reifydb_assertions! {
			let evaluated = self.evaluated_columns(&slot_columns, count)?;
			for (index, ((bare_field, bare_array), (field, array))) in out.iter().zip(&evaluated).enumerate() {
				let bare_view = ColumnView::try_from((bare_array, bare_field.as_ref()))?;
				let view = ColumnView::try_from((array, field.as_ref()))?;
				assert!(
					bare_view.get_type() == view.get_type()
						&& (0..count).all(|row| bare_view.get_value(row) == view.get_value(row)),
					"a bare aggregate output must publish exactly what evaluating it on the slot batch returns; \
					 output {index} differs"
				);
			}
		}
		Ok(out)
	}

	fn evaluated_columns(
		&self,
		slot_columns: &[(FieldRef, ArrayRef)],
		count: usize,
	) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let session = self.eval_session();
		let exec_ctx = session.with_eval(batch(slot_columns.to_vec())?, count);
		ResolvedExpr::evaluate_each(&exec_ctx, &self.lowered_outputs.iter().collect::<Vec<_>>())
	}

	pub(crate) fn eval_session(&self) -> EvalContext<'_> {
		EvalContext {
			params: &self.ctx.params,
			symbols: &self.ctx.symbols,
			routines: &self.routines,
			runtime_context: &self.runtime_context,
			statement: &self.statement,
			identity: self.ctx.identity,
			batch: empty_batch(),
			row_count: 1,
			target: None,
			take: None,
		}
	}
}
