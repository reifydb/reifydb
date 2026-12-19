// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, vec::IntoIter};

use reifydb_codec::row::{bytes::SourceRowBuilder, layout::RowLayout};
use reifydb_core::{
	common::TimeSource,
	error::CoreError,
	interface::catalog::{
		column::Column,
		namespace::Namespace,
		policy::{DataOp, PolicyTargetType},
		series::Series,
		sumtype::SumType,
	},
	internal_error,
};
use reifydb_rql_evaluate::{stack::SymbolTable, tree::row::overlay_row};
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::Constraint,
		datetime::DateTime,
		sumtype::SumTypeId,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	bulk_insert::{
		builder::{ValidationMode, Writer},
		coerce::with_row_note,
		validation::CoercedRows,
	},
	error::EngineError,
	policy::PolicyEvaluator,
	vm::instruction::dml::{
		coerce::key_out_of_range, columns::CastRows, series_insert::variant_tag::VariantTags, time::RowTime,
	},
};

pub(crate) struct Checks<'a> {
	pub(crate) namespace: &'a str,
	pub(crate) name: &'a str,
	pub(crate) columns: &'a [Column],
	pub(crate) auto_increment: bool,
	pub(crate) series: Option<&'a Series>,
	pub(crate) sumtype: Option<&'a SumType>,
	pub(crate) time: &'a TimeSource,
	pub(crate) variant_tags: &'a HashMap<SumTypeId, Vec<u8>>,
}

pub(crate) struct Checked {
	pub(crate) cast: CastRows,
	pub(crate) keys: Vec<u64>,
	pub(crate) tags: Vec<Option<u8>>,
}

struct RowChecker<'a> {
	checks: &'a Checks<'a>,
	key_index: Option<usize>,
	populator: Option<usize>,
	variant_tags: Option<VariantTags<'a>>,
	tag_values: IntoIter<Value>,
	checked: Checked,
}

struct UncheckedRow<'a> {
	index: usize,
	values: &'a [Value],
	filled: &'a [usize],
}

pub(crate) fn check_rows<V: ValidationMode>(checks: &Checks<'_>, coerced: CoercedRows) -> Result<Checked, ValueError> {
	let capacity = coerced.rows.len();
	let mut checker = RowChecker::new(checks, coerced.tags, capacity)?;
	let rows = coerced.rows.into_iter();
	for (row, values) in rows.enumerate() {
		checker.check_row::<V>(row, values)?;
	}
	Ok(checker.checked)
}

impl Checks<'_> {
	fn find_populator(&self) -> Option<usize> {
		self.columns.iter().position(|column| self.is_populator(column))
	}

	fn is_populator(&self, column: &Column) -> bool {
		let TimeSource::Event {
			ts,
		} = self.time
		else {
			return false;
		};
		&column.name == ts && column.dictionary_id.is_none()
	}

	fn list_filled(&self, values: &[Value]) -> Vec<usize> {
		self.columns
			.iter()
			.enumerate()
			.filter(|(index, column)| self.is_filled(column, values, *index))
			.map(|(index, _)| index)
			.collect()
	}

	fn is_filled(&self, column: &Column, values: &[Value], index: usize) -> bool {
		self.auto_increment && column.auto_increment && matches!(values[index], Value::None { .. })
	}
}

impl<'a> RowChecker<'a> {
	fn new(checks: &'a Checks<'a>, tags: Vec<Value>, capacity: usize) -> Result<Self, ValueError> {
		Ok(Self {
			checks,
			key_index: checks.series.map(key_column_index).transpose()?,
			populator: checks.find_populator(),
			variant_tags: checks.sumtype.map(VariantTags::new),
			tag_values: tags.into_iter(),
			checked: Checked {
				cast: CastRows::default(),
				keys: Vec::new(),
				tags: Vec::with_capacity(capacity),
			},
		})
	}

	fn check_row<V>(&mut self, index: usize, values: Vec<Value>) -> Result<(), ValueError>
	where
		V: ValidationMode,
	{
		let filled = self.checks.list_filled(&values);
		let row = UncheckedRow {
			index,
			values: &values,
			filled: &filled,
		};
		self.check_columns::<V>(&row)?;
		self.check_key(&row)?;
		self.resolve_tag()?;
		self.check_time(&row)?;
		self.checked.cast.push(values, filled);
		Ok(())
	}

	fn check_columns<V>(&self, row: &UncheckedRow<'_>) -> Result<(), ValueError>
	where
		V: ValidationMode,
	{
		let columns = self.checks.columns.iter();
		for (index, column) in columns.enumerate() {
			self.check_column::<V>(row, column, index)?;
		}
		Ok(())
	}

	fn check_column<V>(&self, row: &UncheckedRow<'_>, column: &Column, index: usize) -> Result<(), ValueError>
	where
		V: ValidationMode,
	{
		match V::VALIDATED {
			true => self.check_constraint(row, column, index),
			false => self.check_slot(row, column, index),
		}
	}

	fn check_constraint(&self, row: &UncheckedRow<'_>, column: &Column, index: usize) -> Result<(), ValueError> {
		let value = &row.values[index];
		let filled = row.filled.contains(&index);
		if violates_constraint(column, value, filled) {
			return refuse_value(self.checks, column, value, row.index);
		}
		check_variant(self.checks, column, value, row.index)
	}

	fn check_slot(&self, row: &UncheckedRow<'_>, column: &Column, index: usize) -> Result<(), ValueError> {
		let value = &row.values[index];
		let filled = row.filled.contains(&index);
		if violates_slot(column, value, filled) {
			return refuse_value(self.checks, column, value, row.index);
		}
		Ok(())
	}

	fn check_key(&mut self, row: &UncheckedRow<'_>) -> Result<(), ValueError> {
		let (Some(series), Some(index)) = (self.checks.series, self.key_index) else {
			return Ok(());
		};
		let column = &self.checks.columns[index];
		let value = &row.values[index];
		if let Value::None {
			..
		} = value
		{
			return refuse_value(self.checks, column, value, row.index);
		}
		let key = convert_key(series, column, value)?;
		self.checked.keys.push(key);
		Ok(())
	}

	fn resolve_tag(&mut self) -> Result<(), ValueError> {
		let value = self.tag_values.next();
		self.checked.tags.push(match (&mut self.variant_tags, value) {
			(Some(variant_tags), Some(value)) => Some(variant_tags.tag(value)?),
			_ => None,
		});
		Ok(())
	}

	fn check_time(&self, row: &UncheckedRow<'_>) -> Result<(), ValueError> {
		let Some(index) = self.populator else {
			return Ok(());
		};
		let Value::None {
			..
		} = &row.values[index]
		else {
			return Ok(());
		};
		Err(EngineError::TimePopulatorNotDateTime {
			object: self.checks.name.to_string(),
			column: self.checks.columns[index].name.to_string(),
			found: format!("{:?}", Value::none()),
		}
		.into())
	}
}

fn convert_key(series: &Series, column: &Column, value: &Value) -> Result<u64, ValueError> {
	match series.key.key_to_u64(value.clone()) {
		Some(key) if column.dictionary_id.is_none() => Ok(key),
		_ => Err(key_out_of_range(&series.key, value)),
	}
}

fn violates_slot(column: &Column, value: &Value, filled: bool) -> bool {
	matches!(value, Value::None { .. }) && !column.constraint.is_optional() && !filled
}

fn violates_constraint(column: &Column, value: &Value, filled: bool) -> bool {
	let target = column.constraint.get_type();
	if matches!(value, Value::None { .. }) {
		return !column.constraint.is_optional() && !filled;
	}
	let bytes_max = match column.constraint.constraint() {
		Some(Constraint::BytesMax(max)) => Some(usize::from(*max)),
		_ => None,
	};
	match (target, bytes_max, value) {
		(ValueType::Utf8, Some(max), Value::Utf8(text)) => text.len() > max,
		(ValueType::Blob, Some(max), Value::Blob(bytes)) => bytes.len() > max,
		_ => false,
	}
}

fn check_variant(checks: &Checks<'_>, column: &Column, value: &Value, row: usize) -> Result<(), ValueError> {
	let Some(Constraint::SumType(id)) = column.constraint.constraint() else {
		return Ok(());
	};
	let Some(valid) = checks.variant_tags.get(id) else {
		return Err(internal_error!("bulk column {} has no variant tags for sumtype {}", column.name, id));
	};
	match value {
		Value::Uint8(tag) if !valid.contains(tag) => {
			let error = CoreError::SumTypeTagOutOfRange {
				fragment: Fragment::internal(&column.name),
				tag: *tag,
				valid: valid.clone(),
			};
			Err(with_row_note(error.into(), checks.name, row))
		}
		_ => Ok(()),
	}
}

fn refuse_value(checks: &Checks<'_>, column: &Column, value: &Value, row: usize) -> Result<(), ValueError> {
	if matches!(value, Value::None { .. }) && !column.constraint.is_optional() {
		let error = EngineError::NoneNotAllowed {
			fragment: Fragment::internal(&column.name),
			column: format!("{}::{}.{}", checks.namespace, checks.name, column.name),
			column_type: column.constraint.get_type(),
		};
		return Err(with_row_note(error.into(), checks.name, row));
	}
	let mut error = match column.constraint.coerce(&mut value.clone()) {
		Err(error) => error,
		Ok(()) => internal_error!("bulk column {} passed the constraint its scan refused", column.name),
	};
	error.0.fragment = Fragment::internal(&column.name);
	Err(with_row_note(error, checks.name, row))
}

pub(crate) fn key_column_index(series: &Series) -> Result<usize, ValueError> {
	let key_col_name = series.key.column();
	series.columns
		.iter()
		.position(|c| c.name == key_col_name)
		.ok_or_else(|| internal_error!("series {} key column {} not found", series.name, key_col_name))
}

pub(crate) fn has_write_policies(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	namespace: &Namespace,
	object: &str,
	target: PolicyTargetType,
) -> Result<bool, ValueError> {
	let symbols = SymbolTable::new();
	let evaluator = PolicyEvaluator::new(writer.services, &symbols);
	let mut txn = Transaction::Command(txn);
	Ok(evaluator.compile_write_policies(&mut txn, namespace.name(), object, DataOp::Insert, target)?.is_some())
}

pub(crate) fn enforce_write_policies(
	writer: &Writer<'_>,
	txn: &mut CommandTransaction,
	namespace: &Namespace,
	object: &str,
	target: PolicyTargetType,
	columns: &[Column],
	rows: &[Vec<Value>],
) -> Result<(), ValueError> {
	let symbols = SymbolTable::new();
	let evaluator = PolicyEvaluator::new(writer.services, &symbols);
	let mut txn = Transaction::Command(txn);
	let Some(compiled) =
		evaluator.compile_write_policies(&mut txn, namespace.name(), object, DataOp::Insert, target)?
	else {
		return Ok(());
	};
	let layout = RowLayout::overlay(columns.iter().map(|column| {
		(
			column.name.clone(),
			FieldType {
				optional: column.constraint.is_optional(),
				..FieldType::from(column.constraint.get_type())
			},
		)
	}))?;
	let policies = evaluator.bind_rows(&compiled, &layout, txn.identity(), false);
	for values in rows {
		policies.enforce(&overlay_row(values.iter().cloned()))?;
	}
	Ok(())
}

pub(crate) fn stamp<B: SourceRowBuilder>(row: &mut B, times: &RowTime<'_>, now: DateTime) -> Result<(), ValueError> {
	row.set_timestamps(now, now);
	if let Some(time) = times.inserted(row.as_slice(), now)? {
		row.set_time(time);
	}
	Ok(())
}
