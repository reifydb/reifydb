// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{serializer::KeySerializer, value::extend_value_with_direction};
use reifydb_model::{
	interface::catalog::{column::Column, dictionary::Dictionary, view::ViewSortKey},
	internal_err, internal_error,
	key::sort_run::SortRun,
};
use reifydb_value::{
	error::ValueError,
	value::{Value, dictionary::DictionaryEntryId, value_type::scalar::ScalarType},
};

use crate::{
	error::FlowSinkError,
	operator::{sink::SinkRows, source::decode_ids},
	txn::Intern,
};

pub(crate) fn column_dictionaries<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
) -> Result<Vec<(usize, Dictionary)>, ValueError> {
	let mut dict_columns: Vec<(usize, Dictionary)> = Vec::new();
	for (pos, col) in columns.iter().enumerate() {
		if let Some(dict_id) = col.dictionary_id {
			let dictionary = txn.dictionary(dict_id)?.ok_or_else(|| {
				ValueError::from(FlowSinkError::DictionaryNotFound {
					dictionary_id: format!("{:?}", dict_id),
					column: col.name.to_string(),
				})
			})?;
			dict_columns.push((pos, dictionary));
		}
	}
	Ok(dict_columns)
}

pub(crate) fn encode_dictionary_columns<'r, T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	rows: &SinkRows<'r>,
	dict_columns: Vec<(usize, Dictionary)>,
	intern: bool,
) -> Result<SinkRows<'r>, ValueError> {
	let mut replaced: Vec<(usize, Vec<Value>)> = Vec::new();
	for (col_pos, dictionary) in &dict_columns {
		let column = &columns[*col_pos];
		let decoded = column.decoded_type().map_err(|error| {
			internal_error!("dictionary column {} cannot be written: {}", column.name, error)
		})?;
		if (0..rows.len()).all(|row| is_stored_form(&rows.value(row, *col_pos), dictionary, decoded.clone())) {
			continue;
		}
		let mut fresh: Vec<Value> = Vec::new();
		let mut known: Vec<Option<Value>> = Vec::with_capacity(rows.len());
		for row in 0..rows.len() {
			let value = rows.value(row, *col_pos);
			let id = entry_id(&value, dictionary, decoded.clone())?;
			if id.is_none() {
				fresh.push(value.into_owned());
			}
			known.push(id);
		}
		let ids = match (fresh.is_empty(), intern) {
			(true, _) => Vec::new(),
			(false, true) => txn.intern(dictionary, &fresh)?,
			(false, false) => found_ids(txn, columns, *col_pos, dictionary, &fresh)?,
		};
		if ids.len() != fresh.len() {
			return internal_err!(
				"a dictionary batch call answered {} ids for {} values",
				ids.len(),
				fresh.len()
			);
		}
		let mut ids = ids.into_iter();
		let mut values = Vec::with_capacity(known.len());
		for id in known {
			values.push(match id {
				Some(id) => id,
				None => match ids.next() {
					Some(id) => id.to_value(decoded.clone()),
					None => {
						return internal_err!("a dictionary answered fewer ids than values");
					}
				},
			});
		}
		replaced.push((*col_pos, values));
	}
	Ok(rows.replaced(replaced))
}

fn found_ids<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	col_pos: usize,
	dictionary: &Dictionary,
	values: &[Value],
) -> Result<Vec<DictionaryEntryId>, ValueError> {
	txn.find(dictionary, values)?
		.into_iter()
		.map(|id| {
			id.ok_or_else(|| {
				ValueError::from(FlowSinkError::DictionaryEntryNotFound {
					dictionary_id: format!("{:?}", dictionary.id),
					column: columns[col_pos].name.to_string(),
				})
			})
		})
		.collect()
}

fn entry_id(value: &Value, dictionary: &Dictionary, decoded: ScalarType) -> Result<Option<Value>, ValueError> {
	match value {
		Value::DictionaryId(id, _) => {
			Ok(Some(DictionaryEntryId::from_u128(id.to_u128(), dictionary.id_type.clone())?
				.to_value(decoded)))
		}
		Value::None {
			..
		} => Ok(Some(value.clone())),
		_ => Ok(None),
	}
}

fn is_stored_form(value: &Value, dictionary: &Dictionary, decoded: ScalarType) -> bool {
	match value {
		Value::DictionaryId(id, given) => id.id_type() == dictionary.id_type && *given == decoded,
		value => value.is_none(),
	}
}

fn sort_column(columns: &[Column], key: &ViewSortKey) -> Result<usize, ValueError> {
	match columns.iter().position(|column| column.id == key.column) {
		Some(index) => Ok(index),
		None => internal_err!("the view sort names column {} but the view has no such column", key.column.0),
	}
}

pub fn value_sort_runs<T: Intern + ?Sized>(
	txn: &mut T,
	sort: &[ViewSortKey],
	columns: &[Column],
	rows: &SinkRows<'_>,
) -> Result<Vec<SortRun>, ValueError> {
	if sort.is_empty() {
		return Ok(Vec::new());
	}
	let mut runs: Vec<KeySerializer> = (0..rows.len()).map(|_| KeySerializer::new()).collect();
	for key in sort {
		let index = sort_column(columns, key)?;
		let column = &columns[index];
		let mut keys: Vec<Value> = (0..rows.len()).map(|row| rows.value(row, index).into_owned()).collect();
		if let Some(id) = column.dictionary_id
			&& keys.iter().any(|value| matches!(value, Value::DictionaryId(..)))
		{
			let dictionary = txn.dictionary(id)?.ok_or_else(|| {
				ValueError::from(FlowSinkError::DictionaryNotFound {
					dictionary_id: format!("{:?}", id),
					column: column.name.clone(),
				})
			})?;
			keys = decode_ids(txn, &dictionary, &keys)?;
		}
		let key_type = column.constraint.get_type();
		for (run, value) in runs.iter_mut().zip(keys) {
			extend_value_with_direction(
				run,
				&value.adopt(&key_type)?,
				&key_type,
				key.direction.clone().into(),
			)?;
		}
	}
	Ok(runs.into_iter().map(|run| SortRun::from_encoded(run.to_encoded_key())).collect())
}

pub fn dictionary_encode_view_columns<'r, T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	rows: &SinkRows<'r>,
) -> Result<SinkRows<'r>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, rows, dict_columns, true)
}

pub fn dictionary_lookup_view_columns<'r, T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	rows: &SinkRows<'r>,
) -> Result<SinkRows<'r>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, rows, dict_columns, false)
}

pub fn dictionary_lookup_partition_columns<'r, T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	partition_indices: &[usize],
	rows: &SinkRows<'r>,
) -> Result<SinkRows<'r>, ValueError> {
	let mut dict_columns = column_dictionaries(txn, columns)?;
	dict_columns.retain(|(pos, _)| partition_indices.contains(pos));
	encode_dictionary_columns(txn, columns, rows, dict_columns, false)
}
