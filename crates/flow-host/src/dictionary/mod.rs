// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::any::type_name;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowSlot},
};
use reifydb_flow_async::operator::host::HostContext;
use reifydb_model::interface::change::Change;
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::view::in_process::DictionaryValues,
		port::{DiffDictionaries, PortColumn},
	},
};
use reifydb_value::{
	error::{ColumnReadReason, ValueError},
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::ValueType,
	},
};

pub(crate) fn diff_dictionaries(
	host: &mut dyn HostContext,
	input: &[PortColumn],
	layout: &RowLayout,
	change: &Change,
) -> Result<Vec<DiffDictionaries>, ValueError> {
	let resolved = resolved_columns(input, layout);
	change.diffs
		.iter()
		.map(|diff| {
			Ok(DiffDictionaries {
				pre: values_of(host, &resolved, diff.pre().map_or(&[], |rows| rows))?,
				post: values_of(host, &resolved, diff.post().map_or(&[], |rows| rows))?,
			})
		})
		.collect()
}

struct ResolvedColumn<'a> {
	position: usize,
	column: &'a LayoutColumn,
	dictionary: DictionaryId,
}

fn resolved_columns<'a>(input: &[PortColumn], layout: &'a RowLayout) -> Vec<ResolvedColumn<'a>> {
	layout.columns()
		.iter()
		.enumerate()
		.filter(|(_, column)| is_dictionary_id(column.field_type.value_type.clone()))
		.filter(|(_, column)| !reads_entry_ids(input, &column.name))
		.filter_map(|(position, column)| {
			column.field_type.dictionary_id.map(|dictionary| ResolvedColumn {
				position,
				column,
				dictionary,
			})
		})
		.collect()
}

fn is_dictionary_id(value_type: ValueType) -> bool {
	matches!(value_type, ValueType::DictionaryId(_))
}

fn reads_entry_ids(input: &[PortColumn], name: &str) -> bool {
	input.iter().any(|column| column.name == name && is_dictionary_id(column.type_constraint.get_type()))
}

fn values_of(
	host: &mut dyn HostContext,
	resolved: &[ResolvedColumn<'_>],
	rows: &[Row],
) -> Result<DictionaryValues, ValueError> {
	let mut values = DictionaryValues::new();
	if rows.is_empty() {
		return Ok(values);
	}
	for at in resolved {
		let ids = entry_ids(rows, at.column, at.position)?;
		let found = host.dictionary_get(at.dictionary, &ids)?;
		let entries = ids.into_iter().zip(found).filter_map(|(id, value)| Some((id, value?))).collect();
		values.insert(at.position, entries);
	}
	Ok(values)
}

fn entry_ids(rows: &[Row], column: &LayoutColumn, position: usize) -> Result<Vec<DictionaryEntryId>, SdkError> {
	let mut ids = Vec::with_capacity(rows.len());
	for row in rows {
		match cell(row, column, position)? {
			Value::DictionaryId(id, _) => ids.push(id),
			Value::None {
				..
			} => {}
			_ => {
				return Err(SdkError::ColumnRead {
					column: column.name.clone(),
					column_type: column.field_type.value_type.clone(),
					target: type_name::<DictionaryEntryId>(),
					reason: ColumnReadReason::WrongType,
				});
			}
		}
	}
	ids.sort_unstable();
	ids.dedup();
	Ok(ids)
}

fn cell(row: &Row, column: &LayoutColumn, position: usize) -> Result<Value, SdkError> {
	let present = match column.slot {
		_ if row.bases().is_empty() => {
			return row.overlay().get(position).cloned().ok_or_else(|| missing(column));
		}
		RowSlot::Overlay(index) => row.overlay().len() > usize::from(index),
		RowSlot::Base {
			base,
			index,
		} => row.bases()
			.get(usize::from(base))
			.is_some_and(|base| base.shape().get_field(usize::from(index)).is_some()),
		RowSlot::Header {
			base,
			..
		} => row.bases().len() > usize::from(base),
	};
	match present {
		true => Ok(row.value(column.slot)),
		false => Err(missing(column)),
	}
}

fn missing(column: &LayoutColumn) -> SdkError {
	SdkError::InvalidInput(format!("a row carries no cell for column {} at {:?}", column.name, column.slot))
}

#[cfg(test)]
mod tests;
