// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	error::diagnostic::operation::aggregate_group_by_unkeyable, value::column::key::extend_value_bytes,
};
use reifydb_evaluate::tree::ResolvedExpr;
use reifydb_flow::aggregate::SlotKind;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	util::hash::{Hash128, xxh3_128},
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		system_columns::column_view,
		value_type::ValueType,
	},
};

use crate::{
	operator::aggregation::core::{
		Aggregation, BatchGroups, SlotColumn, SlotColumns, SlotInput, SlotViews, check_digest_input,
		first_seen_values,
	},
	window::{coord::ByDateTime, span::WindowSpan},
};

impl Aggregation {
	pub fn compute_groups(&self, columns: &RecordBatch) -> Result<BatchGroups, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(BatchGroups::default());
		}
		if self.lowered_group_by.is_empty() {
			let hash = Hash128::from(0u128);
			return Ok(BatchGroups {
				hashes: vec![hash; row_count],
				values: HashMap::from([(hash, Vec::new())]),
			});
		}

		let session = self.eval_session();
		let exec_ctx = session.with_eval(columns.clone(), row_count);
		let mut group_columns: Vec<(FieldRef, ArrayRef)> = Vec::new();
		for column in ResolvedExpr::evaluate_each(&exec_ctx, &self.lowered_group_by.iter().collect::<Vec<_>>())?
		{
			let ty = ColumnView::try_from(&column)?.get_type();
			if !ty.is_scalar() {
				return Err(ValueError(Box::new(aggregate_group_by_unkeyable(
					Fragment::internal(column.0.name()),
					ty,
				))));
			}
			group_columns.push(column);
		}
		let group_views =
			group_columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;

		let mut rows = vec![Vec::new(); row_count];
		for view in &group_views {
			extend_value_bytes(view, &mut rows)?;
		}
		let hashes: Vec<Hash128> = rows.iter().map(|bytes| xxh3_128(bytes)).collect();
		let values = first_seen_values(&group_views, &hashes);
		Ok(BatchGroups {
			hashes,
			values,
		})
	}

	pub fn evaluate_slot_inputs(&self, columns: &RecordBatch) -> Result<Vec<(FieldRef, ArrayRef)>, ValueError> {
		let mut out = Vec::with_capacity(self.lowered_slot_args.len());
		if !self.lowered_slot_args.is_empty() {
			let row_count = columns.num_rows();
			let session = self.eval_session();
			let exec_ctx = session.with_eval(columns.clone(), row_count);
			out = ResolvedExpr::evaluate_each(
				&exec_ctx,
				&self.lowered_slot_args.iter().collect::<Vec<_>>(),
			)?;
		}
		self.check_digest_inputs(columns, &out)?;
		Ok(out)
	}

	fn check_digest_inputs(
		&self,
		columns: &RecordBatch,
		slot_cols: &[(FieldRef, ArrayRef)],
	) -> Result<(), ValueError> {
		let Some(kinds) = &self.slot_kinds else {
			return Ok(());
		};
		for (slot, (kind, input)) in kinds.iter().zip(self.slot_inputs.iter()).enumerate() {
			let SlotKind::Digest {
				accuracy,
			} = kind
			else {
				continue;
			};
			let data = match input {
				SlotInput::Column(name) => match column_view(columns, name)? {
					Some(column) => column,
					None => continue,
				},
				SlotInput::Expr(idx) => ColumnView::try_from(&slot_cols[*idx])?,
				SlotInput::Star | SlotInput::EventTime => continue,
			};
			check_digest_input(self.digests.function_written(slot), *accuracy, &data)?;
		}
		Ok(())
	}

	pub fn slot_views(
		&self,
		columns: &RecordBatch,
		slot_cols: &[(FieldRef, ArrayRef)],
	) -> Result<SlotViews, ValueError> {
		let row_count = columns.num_rows();
		if row_count == 0 {
			return Ok(SlotViews(Arc::new(SlotColumns(Vec::new()))));
		}
		let array = |(field, array): (FieldRef, ArrayRef)| -> Result<SlotColumn, ValueError> {
			let typed = match ColumnView::try_from((&array, field.as_ref()))?.data {
				ViewData::Float64(a) => Some(SlotColumn::Float64(a.clone())),
				ViewData::Int8(a) => Some(SlotColumn::Int8(a.clone())),
				ViewData::Int16(a) => Some(SlotColumn::Int16(a.clone())),
				ViewData::Int32(a) => Some(SlotColumn::Int32(a.clone())),
				ViewData::Int64(a) => Some(SlotColumn::Int64(a.clone())),
				ViewData::Int128(a) => Some(SlotColumn::Int128(a.clone())),
				_ => None,
			};
			Ok(typed.unwrap_or(SlotColumn::Array(field, array)))
		};
		let slots = self
			.slot_inputs
			.iter()
			.map(|input| -> Result<SlotColumn, ValueError> {
				match input {
					SlotInput::Star => Ok(SlotColumn::Absent),
					SlotInput::Column(name) => match columns.schema_ref().fields().find(name) {
						Some((index, field)) => {
							array((field.clone(), columns.column(index).clone()))
						}
						None => Ok(SlotColumn::Absent),
					},
					SlotInput::Expr(idx) => array(slot_cols[*idx].clone()),
					SlotInput::EventTime => Ok(SlotColumn::EventTime),
				}
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		Ok(SlotViews(Arc::new(SlotColumns(slots))))
	}

	pub(crate) fn span_slot_values(
		&self,
		slot_values: &[Value],
		span: WindowSpan<ByDateTime>,
	) -> Option<Vec<Value>> {
		let kinds = self.slot_kinds.as_ref()?;
		if !kinds.iter().any(|kind| kind.requires_span()) {
			return None;
		}
		let mut out = slot_values.to_vec();
		for (value, kind) in out.iter_mut().zip(kinds.iter()) {
			*value = match kind {
				SlotKind::WindowStart => Value::DateTime(span.start.0),
				SlotKind::WindowEnd => Value::DateTime(span.end.0),
				SlotKind::WindowDuration => {
					Value::Duration(span.end.0.saturating_duration_since(span.start.0))
				}
				_ => continue,
			};
		}
		Some(out)
	}

	pub fn slot_types(&self) -> &[Option<ValueType>] {
		&self.slot_types
	}
}
