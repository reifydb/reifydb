// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::bytes::SourceRowBuilder;
use reifydb_core::{
	common::TimeSource,
	error::CoreError,
	interface::catalog::{
		column::Column,
		namespace::Namespace,
		policy::{DataOp, PolicyTargetType},
		series::Series,
	},
	internal_error,
	value::batch::batch,
};
use reifydb_evaluate::stack::SymbolTable;
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value, column_view::ColumnView, constraint::Constraint, datetime::DateTime, sumtype::SumTypeId,
		value_type::ValueType,
	},
};

use crate::{
	bulk_insert::{
		builder::{ValidationMode, Writer},
		coerce::with_row_note,
		validation::CoercedTags,
	},
	error::EngineError,
	policy::PolicyEvaluator,
	vm::instruction::dml::{coerce::key_out_of_range, time::RowTime},
};

pub(crate) struct Checks<'a> {
	pub(crate) name: &'a str,
	pub(crate) columns: &'a [Column],
	pub(crate) filled: &'a [Vec<usize>],
	pub(crate) series: Option<&'a Series>,
	pub(crate) time: &'a TimeSource,
	pub(crate) variant_tags: &'a HashMap<SumTypeId, Vec<u8>>,
}

pub(crate) struct Checked {
	pub(crate) keys: Vec<u64>,
	pub(crate) tags: Vec<Option<u8>>,
}

pub(crate) fn check_rows<V: ValidationMode>(
	checks: &Checks<'_>,
	columns: &[(FieldRef, ArrayRef)],
	tags: Option<CoercedTags>,
	rows: usize,
) -> Result<Checked, ValueError> {
	let views = columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
	let mut failure: Option<(usize, ValueError)> = None;
	let limit = |failure: &Option<(usize, ValueError)>| failure.as_ref().map_or(rows, |(row, _)| *row);

	if V::VALIDATED {
		for ((column, view), filled) in checks.columns.iter().zip(&views).zip(checks.filled) {
			if let Some(row) = first_constraint_failure(column, view, filled, limit(&failure)) {
				failure = Some((row, constraint_error(column, view.get_value(row), checks.name, row)));
			}
			if let Some((row, error)) =
				first_tag_failure(column, view, checks.variant_tags, limit(&failure))?
			{
				failure = Some((row, with_row_note(error, checks.name, row)));
			}
		}
	}

	let mut keys = Vec::new();
	if let Some(series) = checks.series {
		let index = key_column_index(series)?;
		let (column, view) = (&checks.columns[index], &views[index]);
		let given = series.key.keys_to_u64(view);
		let dictionary_key = column.dictionary_id.is_some();
		for (row, key) in given.iter().enumerate().take(limit(&failure)) {
			if view.none_at(row) {
				failure = Some((row, constraint_error(column, view.get_value(row), checks.name, row)));
				break;
			}
			if dictionary_key || key.is_none() {
				failure = Some((row, key_out_of_range(&series.key, &view.get_value(row))));
				break;
			}
		}
		if failure.is_none() {
			keys = given.into_iter().collect::<Option<Vec<u64>>>().ok_or_else(|| {
				internal_error!("bulk insert into series {} kept a row without a key", series.name)
			})?;
		}
	}

	let mut variant_tags = vec![None; rows];
	if let Some((tags, tag_failure)) = tags {
		variant_tags = tags;
		if let Some((row, error)) = tag_failure
			&& row < limit(&failure)
		{
			failure = Some((row, error));
		}
	}

	if let TimeSource::Event {
		ts,
	} = checks.time && let Some(index) = checks.columns.iter().position(|column| &column.name == ts)
		&& checks.columns[index].dictionary_id.is_none()
	{
		let view = &views[index];
		if let Some(row) = (0..limit(&failure)).find(|&row| view.none_at(row)) {
			failure = Some((
				row,
				EngineError::TimePopulatorNotDateTime {
					object: checks.name.to_string(),
					column: ts.to_string(),
					found: format!("{:?}", Value::none()),
				}
				.into(),
			));
		}
	}

	if let Some((_, error)) = failure {
		return Err(error);
	}
	Ok(Checked {
		keys,
		tags: variant_tags,
	})
}

fn first_constraint_failure(column: &Column, view: &ColumnView<'_>, filled: &[usize], limit: usize) -> Option<usize> {
	let target = column.constraint.get_type();
	let bytes_max = match column.constraint.constraint() {
		Some(Constraint::BytesMax(max)) => Some(usize::from(*max)),
		_ => None,
	};
	(0..limit).find(|&row| {
		if view.none_at(row) {
			return !target.is_option() && filled.binary_search(&row).is_err();
		}
		match (target.inner_type(), bytes_max) {
			(ValueType::Utf8, Some(max)) => view.get_str(row).is_some_and(|text| text.len() > max),
			(ValueType::Blob, Some(max)) => view.get_bytes(row).is_some_and(|bytes| bytes.len() > max),
			_ => false,
		}
	})
}

fn first_tag_failure(
	column: &Column,
	view: &ColumnView<'_>,
	variant_tags: &HashMap<SumTypeId, Vec<u8>>,
	limit: usize,
) -> Result<Option<(usize, ValueError)>, ValueError> {
	let Some(Constraint::SumType(id)) = column.constraint.constraint() else {
		return Ok(None);
	};
	let Some(valid) = variant_tags.get(id) else {
		return Err(internal_error!("bulk column {} has no variant tags for sumtype {}", column.name, id));
	};
	Ok((0..limit).find_map(|row| match view.get_value(row) {
		Value::Uint1(tag) if !valid.contains(&tag) => Some((
			row,
			CoreError::SumTypeTagOutOfRange {
				fragment: Fragment::internal(&column.name),
				tag,
				valid: valid.clone(),
			}
			.into(),
		)),
		_ => None,
	}))
}

fn constraint_error(column: &Column, mut value: Value, name: &str, row: usize) -> ValueError {
	let mut error = match column.constraint.coerce(&mut value) {
		Err(error) => error,
		Ok(()) => internal_error!("bulk column {} passed the constraint its scan refused", column.name),
	};
	error.0.fragment = Fragment::internal(&column.name);
	with_row_note(error, name, row)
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
	columns: &[(FieldRef, ArrayRef)],
) -> Result<(), ValueError> {
	let symbols = SymbolTable::new();
	PolicyEvaluator::new(writer.services, &symbols).enforce_write_policies(
		&mut Transaction::Command(txn),
		namespace.name(),
		object,
		DataOp::Insert,
		&batch(columns.to_vec())?,
		target,
	)
}

pub(crate) fn stamp<B: SourceRowBuilder>(
	row: &mut B,
	times: &RowTime<'_>,
	index: usize,
	now: DateTime,
) -> Result<(), ValueError> {
	row.set_timestamps(now, now);
	if let Some(time) = times.inserted(index, row.as_slice(), now)? {
		row.set_time(time);
	}
	Ok(())
}
