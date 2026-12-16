// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet, VecDeque};

use reifydb_codec::key::{serializer::KeySerializer, value::extend_value_with_direction};
use reifydb_core::{
	interface::catalog::{column::Column, dictionary::Dictionary, view::ViewSortKey},
	internal_err,
	key::sort_run::SortRun,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		value_type::{
			interned::{TypeEntry, TypeRef},
			type_spec::TypeSpec,
		},
	},
};

use crate::{error::FlowSinkError, operator::source::decode_ids, txn::Intern};

pub const KNOWN_IDS_CAP: usize = 65_536;

#[derive(Default)]
pub struct KnownIds {
	by_dictionary: HashMap<DictionaryId, KnownDictionaryIds>,
}

#[derive(Default)]
struct KnownDictionaryIds {
	set: HashSet<u128>,
	order: VecDeque<u128>,
}

impl KnownDictionaryIds {
	fn insert(&mut self, id: u128) {
		if self.set.insert(id) {
			self.order.push_back(id);
			if self.order.len() > KNOWN_IDS_CAP
				&& let Some(oldest) = self.order.pop_front()
			{
				self.set.remove(&oldest);
			}
		}
	}
}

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

pub(crate) fn encode_dictionary_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
	dict_columns: Vec<(usize, Dictionary)>,
	intern: bool,
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	if dict_columns.is_empty() {
		return Ok(None);
	}
	let mut encoded = values.to_vec();
	for (col_pos, dictionary) in &dict_columns {
		let column = &columns[*col_pos];
		let decoded = TypeRef::of(TypeEntry::Spec(TypeSpec::bare(column.constraint.get_type())));
		known_ids(txn, dictionary, values.iter().map(|row| &row[*col_pos]), known)?;
		let mut fresh: Vec<Value> = Vec::new();
		for row in values {
			if entry_id(&row[*col_pos], dictionary, decoded)?.is_none() {
				fresh.push(row[*col_pos].clone());
			}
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
		for row in encoded.iter_mut() {
			row[*col_pos] = match entry_id(&row[*col_pos], dictionary, decoded)? {
				Some(id) => id,
				None => match ids.next() {
					Some(id) => id.to_value(decoded),
					None => {
						return internal_err!("a dictionary answered fewer ids than values");
					}
				},
			};
		}
	}
	Ok(Some(encoded))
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

fn known_ids<'a, T: Intern + ?Sized>(
	txn: &mut T,
	dictionary: &Dictionary,
	cells: impl Iterator<Item = &'a Value>,
	known: &mut KnownIds,
) -> Result<(), ValueError> {
	let known = known.by_dictionary.entry(dictionary.id).or_default();
	let mut seen: HashSet<u128> = HashSet::new();
	let mut ids: Vec<DictionaryEntryId> = Vec::new();
	for cell in cells {
		if let Value::DictionaryId(id, _) = cell
			&& !known.set.contains(&id.to_u128())
			&& seen.insert(id.to_u128())
		{
			ids.push(DictionaryEntryId::from_u128(id.to_u128(), dictionary.id_type.clone())?);
		}
	}
	if ids.is_empty() {
		return Ok(());
	}
	let found = txn.resolve(dictionary, &ids)?;
	if found.len() != ids.len() {
		return internal_err!("a dictionary get answered {} values for {} ids", found.len(), ids.len());
	}
	match found.iter().position(Option::is_none) {
		Some(at) => internal_err!(
			"dictionary {} ({:?}) has no entry for id {}",
			dictionary.name,
			dictionary.id,
			ids[at].to_u128()
		),
		None => {
			for id in &ids {
				known.insert(id.to_u128());
			}
			Ok(())
		}
	}
}

fn entry_id(value: &Value, dictionary: &Dictionary, decoded: TypeRef) -> Result<Option<Value>, ValueError> {
	match value {
		Value::DictionaryId(id, _) => {
			Ok(Some(DictionaryEntryId::from_u128(id.to_u128(), dictionary.id_type)?.to_value(decoded)))
		}
		Value::None {
			..
		} => Ok(Some(value.clone())),
		_ => Ok(None),
	}
}

pub fn value_sort_runs<T: Intern + ?Sized>(
	txn: &mut T,
	sort: &[ViewSortKey],
	columns: &[Column],
	values: &[Vec<Value>],
) -> Result<Vec<SortRun>, ValueError> {
	if sort.is_empty() {
		return Ok(Vec::new());
	}
	let mut rows: Vec<KeySerializer> = values.iter().map(|_| KeySerializer::new()).collect();
	for key in sort {
		let index = key.column.0 as usize;
		let column = &columns[index];
		let mut keys: Vec<Value> = values.iter().map(|row| row[index].clone()).collect();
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
		for (row, value) in rows.iter_mut().zip(keys) {
			extend_value_with_direction(
				row,
				&value.adopt(&key_type)?,
				&key_type,
				key.direction.clone().into(),
			)?;
		}
	}
	Ok(rows.into_iter().map(|row| SortRun::from_encoded(row.to_encoded_key())).collect())
}

pub fn dictionary_encode_view_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, values, dict_columns, true, known)
}

pub fn dictionary_lookup_view_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	values: &[Vec<Value>],
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let dict_columns = column_dictionaries(txn, columns)?;
	encode_dictionary_columns(txn, columns, values, dict_columns, false, known)
}

pub fn dictionary_lookup_partition_columns<T: Intern + ?Sized>(
	txn: &mut T,
	columns: &[Column],
	partition_indices: &[usize],
	values: &[Vec<Value>],
	known: &mut KnownIds,
) -> Result<Option<Vec<Vec<Value>>>, ValueError> {
	let mut dict_columns = column_dictionaries(txn, columns)?;
	dict_columns.retain(|(pos, _)| partition_indices.contains(pos));
	encode_dictionary_columns(txn, columns, values, dict_columns, false, known)
}
