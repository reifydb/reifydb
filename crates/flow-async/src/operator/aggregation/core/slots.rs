// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem::take, sync::Arc};

use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, RowSlot},
};
use reifydb_flow::aggregate::SlotKind;
use reifydb_flow_window::{coord::ByDateTime, span::WindowSpan};
use reifydb_model::{error::diagnostic::operation::aggregate_group_by_unkeyable, internal_err, internal_error};
use reifydb_rql_evaluate::tree::row::RowExpr;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	util::hash::{Hash128, xxh3_128},
	value::{
		Value, datetime::DateTime, partition::extend_hash_key, row_number::RowNumber,
		system_columns::SystemColumn, value_type::ValueType,
	},
};

use crate::operator::aggregation::core::{
	Aggregation, BatchGroups, SlotColumn, SlotColumns, SlotInput, SlotViews, check_digest_input,
};

pub struct BoundInput {
	group_by: Vec<(RowExpr, Option<ValueType>)>,
	slot_args: Vec<RowExpr>,
	columns: Vec<Option<RowSlot>>,
	row_numbers: Option<RowSlot>,
	times: Option<RowSlot>,
}

fn stamp_slot(layout: &RowLayout, column: SystemColumn) -> Option<RowSlot> {
	layout.columns().iter().find(|found| found.name == column.name()).map(|found| found.slot)
}

fn missing_stamp(column: SystemColumn) -> ValueError {
	internal_error!("system column {} is missing", column.name())
}

impl BoundInput {
	pub fn row_numbers(&self, rows: &[Row]) -> Result<Vec<RowNumber>, ValueError> {
		if rows.is_empty() {
			return Ok(Vec::new());
		}
		let slot = self.row_numbers.ok_or_else(|| missing_stamp(SystemColumn::RowNumbers))?;
		rows.iter()
			.map(|row| match row.value(slot) {
				Value::Uint64(number) => Ok(RowNumber(number)),
				other => internal_err!("system column #row_number holds {:?}", other),
			})
			.collect()
	}

	pub fn optional_row_numbers(&self, rows: &[Row]) -> Vec<Option<RowNumber>> {
		rows.iter()
			.map(|row| match self.row_numbers.map(|slot| row.value(slot)) {
				Some(Value::Uint64(number)) => Some(RowNumber(number)),
				_ => None,
			})
			.collect()
	}

	pub fn times(&self, rows: &[Row]) -> Vec<Option<DateTime>> {
		rows.iter()
			.map(|row| match self.times.map(|slot| row.value(slot)) {
				Some(Value::DateTime(time)) => Some(time),
				_ => None,
			})
			.collect()
	}

	pub fn required_times(&self, rows: &[Row]) -> Result<Vec<DateTime>, ValueError> {
		if rows.is_empty() {
			return Ok(Vec::new());
		}
		let slot = self.times.ok_or_else(|| missing_stamp(SystemColumn::Time))?;
		rows.iter()
			.map(|row| match row.value(slot) {
				Value::DateTime(time) => Ok(time),
				Value::None {
					..
				} => internal_err!("window row has no event time, system column #time is none"),
				other => internal_err!("system column #time holds {:?}", other),
			})
			.collect()
	}
}

fn unkeyable(expr: &RowExpr, ty: ValueType) -> ValueError {
	ValueError(Box::new(aggregate_group_by_unkeyable(Fragment::internal(expr.name()), ty)))
}

impl Aggregation {
	pub fn bind_input(&self, layout: &RowLayout) -> Result<BoundInput, ValueError> {
		let session = self.eval_session();
		let group_by = self
			.group_by
			.iter()
			.map(|expression| {
				let expr = RowExpr::bind(expression, layout, &session)?;
				let declared = Some(expr.field_type()?.value_type)
					.filter(|value_type| *value_type != ValueType::Any);
				if let Some(declared) = &declared
					&& !declared.is_key_type()
				{
					return Err(unkeyable(&expr, declared.clone()));
				}
				Ok((expr, declared))
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let slot_args = self
			.slot_args
			.iter()
			.map(|expression| RowExpr::bind(expression, layout, &session))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let columns = self
			.slot_inputs
			.iter()
			.zip(self.slot_kinds.iter().flatten())
			.map(|(input, kind)| {
				let SlotInput::Column(name) = input else {
					return None;
				};
				let index = match kind {
					SlotKind::Count {
						..
					} => layout.resolve(name),
					_ => layout.position(name),
				};
				index.map(|index| layout.columns()[index].slot)
			})
			.collect();
		Ok(BoundInput {
			group_by,
			slot_args,
			columns,
			row_numbers: stamp_slot(layout, SystemColumn::RowNumbers),
			times: stamp_slot(layout, SystemColumn::Time),
		})
	}

	pub fn compute_groups(&self, input: &BoundInput, rows: &[Row]) -> Result<BatchGroups, ValueError> {
		if rows.is_empty() {
			return Ok(BatchGroups::default());
		}
		if input.group_by.is_empty() {
			let hash = Hash128::from(0u128);
			return Ok(BatchGroups {
				hashes: vec![hash; rows.len()],
				values: HashMap::from([(hash, Vec::new())]),
			});
		}
		let mut hashes = Vec::with_capacity(rows.len());
		let mut values: HashMap<Hash128, Vec<Value>> = HashMap::new();
		for row in rows {
			let mut bytes = Vec::new();
			let mut group = Vec::with_capacity(input.group_by.len());
			for (expr, base) in &input.group_by {
				let value = expr.eval(row, &self.statement)?;
				let keyed = match (&value, base) {
					(
						Value::None {
							..
						},
						Some(base),
					) => Value::None {
						inner: base.clone(),
					},
					(
						Value::None {
							..
						},
						None,
					) => value.clone(),
					(present, Some(_)) => present.clone(),
					(present, None) => {
						let ty = present.get_type();
						if !ty.is_key_type() {
							return Err(unkeyable(expr, ty));
						}
						present.clone()
					}
				};
				bytes = extend_hash_key(&keyed, take(&mut bytes));
				group.push(value);
			}
			let hash = xxh3_128(&bytes);
			values.entry(hash).or_insert(group);
			hashes.push(hash);
		}
		Ok(BatchGroups {
			hashes,
			values,
		})
	}

	pub fn slot_views(&self, input: &BoundInput, rows: &[Row]) -> Result<SlotViews, ValueError> {
		if rows.is_empty() {
			return Ok(SlotViews(Arc::new(SlotColumns(Vec::new()))));
		}
		let mut args: Vec<Option<Vec<Value>>> = input
			.slot_args
			.iter()
			.map(|expr| rows.iter().map(|row| expr.eval(row, &self.statement)).collect())
			.collect::<Result<Vec<Vec<Value>>, ValueError>>()?
			.into_iter()
			.map(Some)
			.collect();
		let slots = self
			.slot_inputs
			.iter()
			.zip(&input.columns)
			.map(|(slot_input, column)| match slot_input {
				SlotInput::Star => SlotColumn::Absent,
				SlotInput::Column(_) => match column {
					Some(slot) => {
						SlotColumn::Values(rows.iter().map(|row| row.value(*slot)).collect())
					}
					None => SlotColumn::Absent,
				},
				SlotInput::Expr(index) => match args.get_mut(*index).and_then(Option::take) {
					Some(values) => SlotColumn::Values(values),
					None => SlotColumn::Absent,
				},
				SlotInput::EventTime => SlotColumn::EventTime,
			})
			.collect::<Vec<_>>();
		self.check_digest_inputs(&slots)?;
		Ok(SlotViews(Arc::new(SlotColumns(slots))))
	}

	fn check_digest_inputs(&self, slots: &[SlotColumn]) -> Result<(), ValueError> {
		let Some(kinds) = &self.slot_kinds else {
			return Ok(());
		};
		for (slot, (kind, column)) in kinds.iter().zip(slots).enumerate() {
			let SlotKind::Digest {
				accuracy,
			} = kind
			else {
				continue;
			};
			let SlotColumn::Values(values) = column else {
				continue;
			};
			check_digest_input(self.digests.function_written(slot), *accuracy, values)?;
		}
		Ok(())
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
