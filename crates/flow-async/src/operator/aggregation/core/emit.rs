// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{interface::change::Diff, value::batch::empty_batch};
use reifydb_evaluate::{
	expression::context::EvalContext,
	tree::row::{RowExpr, overlay_row},
};
use reifydb_flow::aggregate::synthetic_aggregate_column_name;
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{
		Value,
		datetime::DateTime,
		value_type::{
			ValueType,
			field::FieldType,
		},
	},
};

use crate::operator::aggregation::core::{Aggregation, EmitRow, column_type, row_types, type_groups};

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
			diffs.push(Diff::insert(self.emit_rows(&rows, ts)?));
		}
		let signatures = || {
			updates.iter()
				.map(|(pre, post)| row_types(pre).into_iter().chain(row_types(post)).collect())
				.collect()
		};
		for members in self.row_groups(updates.len(), signatures) {
			let pres: Vec<&EmitRow> = members.iter().map(|&index| &updates[index].0).collect();
			let posts: Vec<&EmitRow> = members.iter().map(|&index| &updates[index].1).collect();
			diffs.push(Diff::update(self.emit_rows(&pres, ts)?, self.emit_rows(&posts, ts)?));
		}
		for members in self.row_groups(removes.len(), || removes.iter().map(row_types).collect()) {
			let rows: Vec<&EmitRow> = members.iter().map(|&index| &removes[index]).collect();
			diffs.push(Diff::remove(self.emit_rows(&rows, ts)?));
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

	fn emit_rows(&self, rows: &[&EmitRow], ts: DateTime) -> Result<Vec<Row>, ValueError> {
		let slot_count = rows.first().map_or(0, |row| row.slot_values.len());
		let slot_types = (0..slot_count)
			.map(|slot| {
				column_type(
					&synthetic_aggregate_column_name(slot),
					self.slot_types.get(slot).cloned().flatten(),
					rows.iter().map(|row| &row.slot_values[slot]),
				)
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		for (index, name) in self.group_names.iter().enumerate() {
			let declared = self.output_layout.columns()[index]
				.field_type
				.value_type
				.clone()
				.filter(|value_type| !matches!(value_type.inner_type(), ValueType::Any));
			column_type(name, declared, rows.iter().map(|row| &row.group_values[index]))?;
		}
		let outputs = self.output_values(rows, &slot_types)?;
		rows.iter()
			.zip(outputs)
			.map(|(row, outputs)| {
				let time = row.time.unwrap_or_else(|| row.span.map_or(ts, |span| span.start.0));
				Ok(overlay_row(row.group_values.iter().cloned().chain(outputs).chain([
					Value::Uint64(row.row_number.0),
					Value::DateTime(ts),
					Value::DateTime(ts),
					Value::DateTime(time),
				])))
			})
			.collect()
	}

	fn output_values(&self, rows: &[&EmitRow], slot_types: &[ValueType]) -> Result<Vec<Vec<Value>>, ValueError> {
		if self.outputs.is_empty() {
			return Ok(rows.iter().map(|row| row.slot_values.clone()).collect());
		}
		let Some(bare) = &self.bare_outputs else {
			return self.evaluated_values(rows, slot_types);
		};
		let out: Vec<Vec<Value>> = rows
			.iter()
			.map(|row| {
				bare.iter()
					.map(|&slot| match &row.slot_values[slot] {
						Value::None {
							..
						} => Value::none_of(slot_types[slot].inner_type().clone()),
						value => value.clone(),
					})
					.collect()
			})
			.collect();
		reifydb_assertions! {
			let evaluated = self.evaluated_values(rows, slot_types)?;
			for (row, (bare_values, values)) in out.iter().zip(&evaluated).enumerate() {
				assert!(
					bare_values == values,
					"a bare aggregate output must publish exactly what evaluating it on the slot row returns; \
					 row {row} differs"
				);
			}
		}
		Ok(out)
	}

	fn evaluated_values(&self, rows: &[&EmitRow], slot_types: &[ValueType]) -> Result<Vec<Vec<Value>>, ValueError> {
		let layout = RowLayout::overlay(slot_types.iter().enumerate().map(|(slot, value_type)| {
			let optional = !value_type.is_option()
				&& rows.iter().any(|row| matches!(row.slot_values[slot], Value::None { .. }));
			let value_type = match optional {
				true => ValueType::Option(Box::new(value_type.clone())),
				false => value_type.clone(),
			};
			(synthetic_aggregate_column_name(slot), FieldType::from(value_type))
		}))?;
		let session = self.eval_session();
		let exprs = self
			.outputs
			.iter()
			.map(|expression| RowExpr::bind(expression, &layout, &session))
			.collect::<Result<Vec<_>, ValueError>>()?;
		rows.iter()
			.map(|row| {
				let slots = overlay_row(row.slot_values.iter().cloned());
				exprs.iter().map(|expr| expr.eval(&slots, &self.statement)).collect()
			})
			.collect()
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
