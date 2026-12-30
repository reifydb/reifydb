// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_model::{error::CoreError, internal_error};
use reifydb_rql_evaluate::{
	stack::{Variable, strip_dollar_prefix},
	tree::row::overlay_row,
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	reifydb_assertions,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::vm::{exec::bound::VmOp, vm::Vm};

type RowSet = (Arc<RowLayout>, Arc<Vec<Row>>);

impl Vm {
	pub(crate) fn exec_append(
		&mut self,
		target: &Fragment,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let target_name = target.text();
		let name = strip_dollar_prefix(target_name);
		let incoming = self.pop_rows()?;
		let Some(existing) = self.append_target(name)? else {
			return self.declare_rows(name, incoming);
		};
		check_user_columns(&existing.0, &incoming.0, name, target)?;
		let existing_targets = widened_types(&existing.0, &incoming.0);
		let incoming_targets = widened_types(&incoming.0, &existing.0);
		let widened_existing = self.widened(existing, existing_targets, statement)?;
		let widened_incoming = self.widened(incoming, incoming_targets, statement)?;
		let appended = appended(widened_existing, widened_incoming, target)?;
		self.reassign_rows(name, appended)
	}

	fn pop_rows(&mut self) -> Result<RowSet, ValueError> {
		match self.stack.pop()? {
			Variable::Rows {
				layout,
				rows,
			} => Ok((layout, rows)),
			_ => Err(internal_error!("APPEND requires columns/result set data on stack")),
		}
	}

	fn append_target(&self, name: &str) -> Result<Option<RowSet>, ValueError> {
		match self.symbols.get(name) {
			Some(Variable::Rows {
				layout,
				rows,
			}) => Ok(Some((layout.clone(), rows.clone()))),
			Some(Variable::Scalar {
				value,
				field_type,
			}) => Ok(Some((
				Arc::new(RowLayout::overlay([(name.to_string(), field_type.clone())])?),
				Arc::new(vec![overlay_row([value.clone()])]),
			))),
			None => Ok(None),
			Some(Variable::Closure(_))
			| Some(Variable::ForIterator {
				..
			}) => Err(TypeError::Runtime {
				kind: RuntimeErrorKind::AppendTargetNotResultSet {
					name: name.to_string(),
				},
				message: format!("Cannot APPEND to variable '{}' because it is not a result set", name),
			}
			.into()),
		}
	}

	fn declare_rows(&mut self, name: &str, (layout, rows): RowSet) -> Result<(), ValueError> {
		self.symbols.set(name.to_string(), Variable::rows(layout, rows), true)
	}

	fn widened(
		&mut self,
		side: RowSet,
		targets: Vec<Option<FieldType>>,
		statement: &StatementContext,
	) -> Result<RowSet, ValueError> {
		if targets.iter().all(Option::is_none) {
			return Ok(side);
		}
		let rows = self.widened_rows(&side, &targets, statement)?;
		let layout = widened_layout(&side.0, targets)?;
		let layout = Arc::new(layout);
		let rows = Arc::new(rows);
		Ok((layout, rows))
	}

	fn widened_rows(
		&mut self,
		side: &RowSet,
		targets: &[Option<FieldType>],
		statement: &StatementContext,
	) -> Result<Vec<Row>, ValueError> {
		let (layout, rows) = side;
		let mut widened_rows = Vec::with_capacity(rows.len());
		for row in rows.iter() {
			let mut values = Vec::with_capacity(layout.columns().len());
			for (column, target) in layout.columns().iter().zip(targets) {
				let value = row.value(column.slot);
				let Some(target) = target else {
					values.push(value);
					continue;
				};
				let operands =
					vec![(value, column.field_type.clone()), (Value::none(), target.clone())];
				self.exec_bound_op(VmOp::Cast, operands, statement)?;
				values.push(self.pop_value()?);
			}
			widened_rows.push(overlay_row(values));
		}
		Ok(widened_rows)
	}

	fn reassign_rows(&mut self, name: &str, (layout, rows): RowSet) -> Result<(), ValueError> {
		self.symbols.reassign(name.to_string(), Variable::rows(layout, rows))
	}
}

fn widened_type(column: &LayoutColumn, other: &RowLayout) -> Option<FieldType> {
	let theirs = &other.columns()[other.position(&column.name)?];
	let mine_type = column.field_type.value_type.clone();
	let theirs_type = theirs.field_type.value_type.clone();
	if mine_type == theirs_type || !mine_type.is_number() || !theirs_type.is_number() {
		return None;
	}
	let target = ValueType::promote(mine_type.clone(), theirs_type);
	if target == mine_type {
		return None;
	}
	Some(FieldType {
		optional: column.field_type.optional,
		..FieldType::from(target)
	})
}

fn unified_type(lead: &LayoutColumn, part: &LayoutColumn, target: &Fragment) -> Result<FieldType, ValueError> {
	if lead.field_type == part.field_type {
		return Ok(lead.field_type.clone());
	}
	let (lead_type, part_type) = (&lead.field_type.value_type, &part.field_type.value_type);
	let inner = match (lead.field_type.is_optional_any(), part.field_type.is_optional_any()) {
		(true, false) => part_type.clone(),
		(false, true) => lead_type.clone(),
		_ if lead_type == part_type => lead_type.clone(),
		_ => {
			return refuse_column_type(lead, part, target);
		}
	};
	let optional = lead.field_type.optional || part.field_type.optional;
	let sumtype = match lead.field_type.sumtype == part.field_type.sumtype {
		true => lead.field_type.sumtype,
		false => None,
	};
	Ok(FieldType {
		optional,
		sumtype,
		..FieldType::from(inner)
	})
}

fn refuse_column_type(lead: &LayoutColumn, part: &LayoutColumn, target: &Fragment) -> Result<FieldType, ValueError> {
	let name = strip_dollar_prefix(target.text());
	let existing = format!("{}: {}", lead.name, lead.field_type.value_type);
	let incoming = format!("{}: {}", part.name, part.field_type.value_type);
	Err(TypeError::Runtime {
		kind: RuntimeErrorKind::AppendColumnMismatch {
			name: name.to_string(),
			existing: vec![existing.clone()],
			incoming: vec![incoming.clone()],
			fragment: target.clone(),
		},
		message: format!(
			"Cannot APPEND to '${name}': existing column [{existing}] does not match incoming column [{incoming}]."
		),
	}
	.into())
}

fn check_user_columns(
	existing: &RowLayout,
	incoming: &RowLayout,
	name: &str,
	target: &Fragment,
) -> Result<(), ValueError> {
	let existing_names: Vec<String> = existing.user_columns().map(|column| column.name.clone()).collect();
	let incoming_names: Vec<String> = incoming.user_columns().map(|column| column.name.clone()).collect();
	if existing_names != incoming_names {
		return Err(TypeError::Runtime {
			kind: RuntimeErrorKind::AppendColumnMismatch {
				name: name.to_string(),
				existing: existing_names.clone(),
				incoming: incoming_names.clone(),
				fragment: target.clone(),
			},
			message: format!(
				"Cannot APPEND to '${}': existing column [{}] does not match incoming column [{}].",
				name,
				existing_names.join(", "),
				incoming_names.join(", "),
			),
		}
		.into());
	}
	Ok(())
}

fn widened_types(layout: &RowLayout, other: &RowLayout) -> Vec<Option<FieldType>> {
	let columns = layout.columns();
	let count = columns.len();
	let mut types = Vec::with_capacity(count);
	for column in columns {
		add_widened_type(&mut types, column, other);
	}
	types
}

fn add_widened_type(types: &mut Vec<Option<FieldType>>, column: &LayoutColumn, other: &RowLayout) {
	let widened = widened_type(column, other);
	types.push(widened);
}

fn widened_layout(layout: &RowLayout, targets: Vec<Option<FieldType>>) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(
		layout.columns().iter().zip(targets).map(|(column, target)| {
			(column.name.clone(), target.unwrap_or_else(|| column.field_type.clone()))
		}),
	)
}

fn appended(existing: RowSet, incoming: RowSet, target: &Fragment) -> Result<RowSet, ValueError> {
	if incoming.1.is_empty() {
		return Ok(existing);
	}
	if existing.0.columns().is_empty() {
		return Ok(incoming);
	}
	check_column_names(&existing.0, &incoming.0)?;
	if existing.0 != incoming.0 {
		return unified(&existing, &incoming, target);
	}
	let joined = joined(existing, &incoming.1);
	Ok(joined)
}

fn check_column_names(existing: &RowLayout, incoming: &RowLayout) -> Result<(), ValueError> {
	let (existing_columns, incoming_columns) = (existing.columns(), incoming.columns());
	if existing_columns.len() != incoming_columns.len() {
		return Err(CoreError::ResultSetError {
			message: "mismatched column count".to_string(),
		}
		.into());
	}
	for (index, (lead, part)) in existing_columns.iter().zip(incoming_columns).enumerate() {
		if lead.name != part.name {
			return Err(CoreError::ResultSetError {
				message: format!(
					"column name mismatch at index {}: '{}' vs '{}'",
					index, lead.name, part.name,
				),
			}
			.into());
		}
	}
	Ok(())
}

fn unified(existing: &RowSet, incoming: &RowSet, target: &Fragment) -> Result<RowSet, ValueError> {
	let layout = unified_layout(&existing.0, &incoming.0, target)?;
	let rows = adopted_rows(&layout, existing, incoming)?;
	let layout = Arc::new(layout);
	let rows = Arc::new(rows);
	Ok((layout, rows))
}

fn unified_layout(existing: &RowLayout, incoming: &RowLayout, target: &Fragment) -> Result<RowLayout, ValueError> {
	let mut fields = Vec::new();
	let parts = incoming.columns();
	let leads = existing.columns();
	let leads = leads.iter();
	for (lead, part) in leads.zip(parts) {
		add_unified_field(&mut fields, lead, part, target)?;
	}
	RowLayout::overlay(fields)
}

fn add_unified_field(
	fields: &mut Vec<(String, FieldType)>,
	lead: &LayoutColumn,
	part: &LayoutColumn,
	target: &Fragment,
) -> Result<(), ValueError> {
	let name = lead.name.clone();
	let unified = unified_type(lead, part, target)?;
	fields.push((name, unified));
	Ok(())
}

fn adopted_rows(layout: &RowLayout, existing: &RowSet, incoming: &RowSet) -> Result<Vec<Row>, ValueError> {
	let mut rows = Vec::with_capacity(existing.1.len() + incoming.1.len());
	for (side, side_rows) in [existing, incoming] {
		for row in side_rows.iter() {
			rows.push(overlay_row(
				side.values(row)
					.into_iter()
					.zip(layout.columns())
					.map(|(value, column)| value.adopt(&column.field_type.value_type))
					.collect::<Result<Vec<_>, ValueError>>()?,
			));
		}
	}
	reifydb_assertions! {
		layout.assert_rows(&rows);
	}
	Ok(rows)
}

fn joined(existing: RowSet, incoming: &[Row]) -> RowSet {
	let mut rows = Vec::with_capacity(existing.1.len() + incoming.len());
	rows.extend(existing.1.iter().cloned());
	rows.extend(incoming.iter().cloned());
	(existing.0, Arc::new(rows))
}
