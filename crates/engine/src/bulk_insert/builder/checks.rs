// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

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
use reifydb_evaluate::{stack::SymbolTable, tree::row::overlay_row};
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

pub(crate) fn check_rows<V: ValidationMode>(checks: &Checks<'_>, coerced: CoercedRows) -> Result<Checked, ValueError> {
	let key_index = checks.series.map(key_column_index).transpose()?;
	let populator = match checks.time {
		TimeSource::Event {
			ts,
		} => checks
			.columns
			.iter()
			.position(|column| &column.name == ts && column.dictionary_id.is_none())
			.map(|index| (index, ts)),
		_ => None,
	};
	let mut variant_tags = checks.sumtype.map(VariantTags::new);
	let mut tag_values = coerced.tags.into_iter();
	let mut cast = CastRows::default();
	let mut keys = Vec::new();
	let mut tags = Vec::with_capacity(coerced.rows.len());
	for (row, values) in coerced.rows.into_iter().enumerate() {
		let filled: Vec<usize> = checks
			.columns
			.iter()
			.enumerate()
			.filter(|(index, column)| {
				checks.auto_increment
					&& column.auto_increment && matches!(values[*index], Value::None { .. })
			})
			.map(|(index, _)| index)
			.collect();
		if V::VALIDATED {
			for (index, column) in checks.columns.iter().enumerate() {
				if violates_constraint(column, &values[index], filled.contains(&index)) {
					return Err(constraint_error(checks, column, values[index].clone(), row));
				}
				if let Some(error) = tag_failure(column, &values[index], checks.variant_tags)? {
					return Err(with_row_note(error, checks.name, row));
				}
			}
		} else {
			for (index, column) in checks.columns.iter().enumerate() {
				if violates_slot(column, &values[index], filled.contains(&index)) {
					return Err(constraint_error(checks, column, values[index].clone(), row));
				}
			}
		}
		if let (Some(series), Some(index)) = (checks.series, key_index) {
			let column = &checks.columns[index];
			let value = &values[index];
			if matches!(value, Value::None { .. }) {
				return Err(constraint_error(checks, column, value.clone(), row));
			}
			match series.key.key_to_u64(value.clone()) {
				Some(key) if column.dictionary_id.is_none() => keys.push(key),
				_ => return Err(key_out_of_range(&series.key, value)),
			}
		}
		let tag = tag_values.next();
		tags.push(match (&mut variant_tags, tag) {
			(Some(variant_tags), Some(tag)) => Some(variant_tags.tag(tag)?),
			_ => None,
		});
		if let Some((index, ts)) = populator
			&& matches!(values[index], Value::None { .. })
		{
			return Err(EngineError::TimePopulatorNotDateTime {
				object: checks.name.to_string(),
				column: ts.to_string(),
				found: format!("{:?}", Value::none()),
			}
			.into());
		}
		cast.push(values, filled);
	}
	Ok(Checked {
		cast,
		keys,
		tags,
	})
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

fn tag_failure(
	column: &Column,
	value: &Value,
	variant_tags: &HashMap<SumTypeId, Vec<u8>>,
) -> Result<Option<ValueError>, ValueError> {
	let Some(Constraint::SumType(id)) = column.constraint.constraint() else {
		return Ok(None);
	};
	let Some(valid) = variant_tags.get(id) else {
		return Err(internal_error!("bulk column {} has no variant tags for sumtype {}", column.name, id));
	};
	Ok(match value {
		Value::Uint8(tag) if !valid.contains(tag) => Some(CoreError::SumTypeTagOutOfRange {
			fragment: Fragment::internal(&column.name),
			tag: *tag,
			valid: valid.clone(),
		}
		.into()),
		_ => None,
	})
}

fn constraint_error(checks: &Checks<'_>, column: &Column, mut value: Value, row: usize) -> ValueError {
	if matches!(value, Value::None { .. }) && !column.constraint.is_optional() {
		let error = EngineError::NoneNotAllowed {
			fragment: Fragment::internal(&column.name),
			column: format!("{}::{}.{}", checks.namespace, checks.name, column.name),
			column_type: column.constraint.get_type(),
		};
		return with_row_note(error.into(), checks.name, row);
	}
	let mut error = match column.constraint.coerce(&mut value) {
		Err(error) => error,
		Ok(()) => internal_error!("bulk column {} passed the constraint its scan refused", column.name),
	};
	error.0.fragment = Fragment::internal(&column.name);
	with_row_note(error, checks.name, row)
}

pub(crate) fn key_column_index(series: &Series) -> Result<usize, ValueError> {
	let key_col_name = series.key.column();
	series.columns
		.iter()
		.position(|c| c.name == key_col_name)
		.ok_or_else(|| internal_error!("series {} key column {} not found", series.name, key_col_name))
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
