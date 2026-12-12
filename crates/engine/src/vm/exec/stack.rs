// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::{
	frame::{
		Frame,
		enum_names::{EnumVariants, name_enums},
	},
	row::{
		layout::{LayoutColumn, RowLayout},
		view::Row,
	},
};
use reifydb_core::{error::CoreError, internal_error};
use reifydb_evaluate::{
	stack::{Variable, strip_dollar_prefix},
	tree::row::overlay_row,
};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	reifydb_assertions,
	value::{
		Value,
		sumtype::SumTypeId,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::vm::{exec::bound::VmOp, services::Services, vm::Vm};

impl<'a> Vm<'a> {
	pub(crate) fn exec_make_list(&mut self, count: usize) -> Result<(), ValueError> {
		let items = self.pop_scalars(count)?;
		self.exec_push_const(&Value::list_literal(items))
	}

	pub(crate) fn exec_make_record(&mut self, fields: &[String]) -> Result<(), ValueError> {
		let values = self.pop_scalars(fields.len())?;
		self.exec_push_const(&Value::record_literal(fields.iter().cloned().zip(values).collect()))
	}

	fn pop_scalars(&mut self, count: usize) -> Result<Vec<Value>, ValueError> {
		let mut values = Vec::with_capacity(count);
		for _ in 0..count {
			let mut value = self.pop_value()?;
			while let Value::Any(inner) = value {
				value = *inner;
			}
			values.push(value);
		}
		values.reverse();
		Ok(values)
	}

	pub(crate) fn exec_push_const(&mut self, value: &Value) -> Result<(), ValueError> {
		self.stack.push(Variable::scalar(value.clone()));
		Ok(())
	}

	pub(crate) fn exec_push_none(&mut self) -> Result<(), ValueError> {
		self.stack.push(Variable::scalar(Value::none()));
		Ok(())
	}

	pub(crate) fn exec_pop(&mut self) -> Result<(), ValueError> {
		self.stack.pop()?;
		Ok(())
	}

	pub(crate) fn exec_dup(&mut self) -> Result<(), ValueError> {
		let value = self.stack.pop()?;
		let cloned = value.clone();
		self.stack.push(value);
		self.stack.push(cloned);
		Ok(())
	}

	pub(crate) fn exec_emit(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<Frame>,
		column: &str,
	) -> Result<(), ValueError> {
		let Some(value) = self.stack.pop().ok() else {
			return Ok(());
		};
		match value {
			Variable::Rows {
				layout,
				rows,
			}
			| Variable::ForIterator {
				layout,
				rows,
				..
			} => self.emit_rows(&layout, Arc::unwrap_or_clone(rows), services, tx, result),
			Variable::Scalar {
				value,
				field_type,
			} => {
				let layout = RowLayout::overlay([(column.to_string(), field_type.clone())])?;
				self.emit_rows(&layout, vec![overlay_row([value.clone()])], services, tx, result)?;
				self.emitted_scalar =
					Some((Variable::typed_scalar(value, field_type), column.to_string()));
				Ok(())
			}
			Variable::Closure(_) => {
				let layout = RowLayout::overlay([(column.to_string(), FieldType::optional_any())])?;
				result.push(Frame::new(&layout, vec![overlay_row([Value::none()])])?);
				self.emitted_scalar = Some((Variable::scalar(Value::none()), column.to_string()));
				Ok(())
			}
		}
	}

	pub(crate) fn emit_rows(
		&mut self,
		layout: &RowLayout,
		rows: Vec<Row>,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
		result: &mut Vec<Frame>,
	) -> Result<(), ValueError> {
		let (layout, rows) = named_enums(layout, rows, services, tx)?;
		result.push(Frame::new(&layout, rows)?);
		self.emitted_scalar = None;
		Ok(())
	}

	pub(crate) fn exec_append(
		&mut self,
		target: &Fragment,
		statement: &StatementContext,
	) -> Result<(), ValueError> {
		let clean_name = strip_dollar_prefix(target.text());
		let incoming = match self.stack.pop()? {
			Variable::Rows {
				layout,
				rows,
			} => (layout, rows),
			_ => {
				return Err(internal_error!("APPEND requires columns/frame data on stack"));
			}
		};

		let existing = match self.symbols.get(clean_name) {
			Some(Variable::Rows {
				layout,
				rows,
			}) => (layout.clone(), rows.clone()),
			Some(Variable::Scalar {
				value,
				field_type,
			}) => (
				Arc::new(RowLayout::overlay([(clean_name.to_string(), field_type.clone())])?),
				Arc::new(vec![overlay_row([value.clone()])]),
			),
			None => {
				self.symbols.set(
					clean_name.to_string(),
					Variable::rows(incoming.0, incoming.1),
					true,
				)?;
				return Ok(());
			}
			Some(Variable::Closure(_))
			| Some(Variable::ForIterator {
				..
			}) => {
				return Err(TypeError::Runtime {
					kind: RuntimeErrorKind::AppendTargetNotFrame {
						name: clean_name.to_string(),
					},
					message: format!(
						"Cannot APPEND to variable '{}' because it is not a Frame",
						clean_name
					),
				}
				.into());
			}
		};

		let existing_names: Vec<String> = existing.0.user_columns().map(|column| column.name.clone()).collect();
		let incoming_names: Vec<String> = incoming.0.user_columns().map(|column| column.name.clone()).collect();
		if existing_names != incoming_names {
			return Err(TypeError::Runtime {
				kind: RuntimeErrorKind::AppendColumnMismatch {
					name: clean_name.to_string(),
					existing: existing_names.clone(),
					incoming: incoming_names.clone(),
					fragment: target.clone(),
				},
				message: format!(
					"Cannot APPEND to '${}': existing column {} does not match incoming column {}.",
					clean_name,
					format_column_list(&existing_names),
					format_column_list(&incoming_names),
				),
			}
			.into());
		}
		let widened_existing = self.widened(&existing, &incoming.0, statement)?;
		let widened_incoming = self.widened(&incoming, &existing.0, statement)?;
		let (layout, rows) = appended(widened_existing, widened_incoming)?;
		self.symbols.reassign(clean_name.to_string(), Variable::rows(layout, rows))?;
		Ok(())
	}

	fn widened(
		&mut self,
		side: &RowSet,
		other: &RowLayout,
		statement: &StatementContext,
	) -> Result<RowSet, ValueError> {
		let (layout, rows) = side;
		let targets: Vec<Option<FieldType>> =
			layout.columns().iter().map(|column| widened_type(column, other)).collect();
		if targets.iter().all(Option::is_none) {
			return Ok((layout.clone(), rows.clone()));
		}
		let mut widened_rows = Vec::with_capacity(rows.len());
		for row in rows.iter() {
			let mut values = Vec::with_capacity(layout.columns().len());
			for (column, target) in layout.columns().iter().zip(&targets) {
				let value = row.value(column.slot);
				values.push(match target {
					Some(target) => {
						self.cast_value(value, &column.field_type, target, statement)?
					}
					None => value,
				});
			}
			widened_rows.push(overlay_row(values));
		}
		let widened_layout =
			RowLayout::overlay(layout.columns().iter().zip(targets).map(|(column, target)| {
				(column.name.clone(), target.unwrap_or_else(|| column.field_type.clone()))
			}))?;
		Ok((Arc::new(widened_layout), Arc::new(widened_rows)))
	}

	fn cast_value(
		&mut self,
		value: Value,
		from: &FieldType,
		to: &FieldType,
		statement: &StatementContext,
	) -> Result<Value, ValueError> {
		self.exec_bound_op(VmOp::Cast, vec![(value, from.clone()), (Value::none(), to.clone())], statement)?;
		self.pop_value()
	}

	pub(crate) fn register_enums(
		&mut self,
		services: &Arc<Services>,
		tx: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		let ids: Vec<SumTypeId> = match self.stack.peek() {
			Some(Variable::Rows {
				layout,
				..
			}) => layout.columns().iter().filter_map(|column| column.field_type.sumtype).collect(),
			Some(Variable::Scalar {
				field_type,
				..
			}) => field_type.sumtype.into_iter().collect(),
			_ => return Ok(()),
		};
		for id in ids {
			if self.symbols.has_enum(id) {
				continue;
			}
			let sumtype = services.catalog.get_sumtype(tx, id)?;
			if sumtype.variants.iter().any(|variant| !variant.fields.is_empty()) {
				continue;
			}
			let namespace = services.catalog.get_namespace(tx, sumtype.namespace)?;
			let variants =
				sumtype.variants.into_iter().map(|variant| (variant.tag, variant.name)).collect();
			self.symbols.set_enum(id, format!("{}::{}", namespace.name(), sumtype.name), variants);
		}
		self.scalar_enum_to_variant()
	}

	fn scalar_enum_to_variant(&mut self) -> Result<(), ValueError> {
		let Some(Variable::Scalar {
			value,
			field_type: FieldType {
				sumtype: Some(id),
				..
			},
		}) = self.stack.peek()
		else {
			return Ok(());
		};
		let Some(named) = self.symbols.enum_variant(*id, value, "value")? else {
			return Ok(());
		};
		self.stack.pop()?;
		self.stack.push(Variable::scalar(named));
		Ok(())
	}
}

type RowSet = (Arc<RowLayout>, Arc<Vec<Row>>);

fn format_column_list(names: &[String]) -> String {
	format!("[{}]", names.join(", "))
}

fn named_enums(
	layout: &RowLayout,
	rows: Vec<Row>,
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let mut names = EnumVariants::new();
	for id in layout.columns().iter().filter_map(|column| column.field_type.sumtype) {
		if names.contains_key(&id) {
			continue;
		}
		let sumtype = services.catalog.get_sumtype(tx, id)?;
		let namespace = services.catalog.get_namespace(tx, sumtype.namespace)?;
		let variants = sumtype.variants.iter().map(|variant| (variant.tag, variant.name.clone())).collect();
		names.insert(id, (format!("{}::{}", namespace.name(), sumtype.name), variants));
	}
	name_enums(layout, rows, &names)
}

fn widened_type(column: &LayoutColumn, other: &RowLayout) -> Option<FieldType> {
	let theirs = other.columns().iter().find(|theirs| theirs.name == column.name)?;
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

fn appended(existing: RowSet, incoming: RowSet) -> Result<RowSet, ValueError> {
	if incoming.1.is_empty() {
		return Ok(existing);
	}
	if existing.0.columns().is_empty() {
		return Ok(incoming);
	}
	let (existing_columns, incoming_columns) = (existing.0.columns(), incoming.0.columns());
	if existing_columns.len() != incoming_columns.len() {
		return Err(CoreError::FrameError {
			message: "mismatched column count".to_string(),
		}
		.into());
	}
	for (index, (lead, part)) in existing_columns.iter().zip(incoming_columns).enumerate() {
		if lead.name != part.name {
			return Err(CoreError::FrameError {
				message: format!(
					"column name mismatch at index {}: '{}' vs '{}'",
					index, lead.name, part.name,
				),
			}
			.into());
		}
	}
	if existing.0 == incoming.0 {
		let mut rows = Vec::with_capacity(existing.1.len() + incoming.1.len());
		rows.extend(existing.1.iter().cloned());
		rows.extend(incoming.1.iter().cloned());
		return Ok((existing.0, Arc::new(rows)));
	}
	let layout = RowLayout::overlay(
		existing_columns
			.iter()
			.zip(incoming_columns)
			.map(|(lead, part)| Ok((lead.name.clone(), unified_type(lead, part)?)))
			.collect::<Result<Vec<_>, ValueError>>()?,
	)?;
	let mut rows = Vec::with_capacity(existing.1.len() + incoming.1.len());
	for (side, side_rows) in [(&existing.0, &existing.1), (&incoming.0, &incoming.1)] {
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
	Ok((Arc::new(layout), Arc::new(rows)))
}

fn unified_type(lead: &LayoutColumn, part: &LayoutColumn) -> Result<FieldType, ValueError> {
	if lead.field_type == part.field_type {
		return Ok(lead.field_type.clone());
	}
	let (lead_type, part_type) = (&lead.field_type.value_type, &part.field_type.value_type);
	let untyped = FieldType::optional_any();
	let inner = match (lead.field_type == untyped, part.field_type == untyped) {
		(true, false) => part_type.clone(),
		(false, true) => lead_type.clone(),
		_ if lead_type == part_type => lead_type.clone(),
		_ => {
			return Err(internal_error!(
				"APPEND column {} joins {:?} and {:?}",
				lead.name,
				lead.field_type,
				part.field_type
			));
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
