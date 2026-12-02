// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_core::{
	interface::catalog::{
		dictionary::Dictionary,
		view::{View, ViewSortKey},
	},
	internal_err,
	key::sort_run::SortRun,
	value::{
		batch::batch,
		column::{
			dictionary::{decode_dictionary_ids, gather_dictionary_values, scatter_dictionary_ids},
			factory::dictionary_id,
		},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		container::dictionary_array,
		dictionary::DictionaryEntryId,
	},
};

use crate::{error::FlowSinkError, operator::sink::view::sort_runs, txn::Intern};

pub(crate) fn view_dictionaries<T: Intern + ?Sized>(
	txn: &mut T,
	view: &View,
) -> Result<Vec<(usize, Dictionary)>, ValueError> {
	let mut dict_columns: Vec<(usize, Dictionary)> = Vec::new();
	for (pos, col) in view.columns().iter().enumerate() {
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

pub(crate) fn lookup_dictionary_columns<T: Intern + ?Sized>(
	txn: &mut T,
	view: &View,
	columns: &RecordBatch,
	dict_columns: Vec<(usize, Dictionary)>,
) -> Result<Option<RecordBatch>, ValueError> {
	if dict_columns.is_empty() {
		return Ok(None);
	}

	let mut encoded = pairs(columns);
	for (col_pos, dictionary) in &dict_columns {
		let (field, array) = &encoded[*col_pos];
		let views = [ColumnView::try_from((array, field.as_ref()))?];
		if let Some(ids) = entry_ids(&views[0], dictionary)? {
			encoded[*col_pos] = dictionary_id(field.name(), ids);
			continue;
		}
		let mut values = Vec::new();
		gather_dictionary_values(&views, &mut values);
		let ids = if values.is_empty() {
			Vec::new()
		} else {
			txn.find(dictionary, &values)?
		};
		if ids.len() != values.len() {
			return internal_err!(
				"a dictionary batch find answered {} ids for {} values",
				ids.len(),
				values.len()
			);
		}
		let ids = ids
			.into_iter()
			.map(|id| {
				id.ok_or_else(|| {
					ValueError::from(FlowSinkError::DictionaryEntryNotFound {
						dictionary_id: format!("{:?}", dictionary.id),
						column: view.columns()[*col_pos].name.to_string(),
					})
				})
			})
			.collect::<Result<Vec<_>, ValueError>>()?;
		let ids = scatter_dictionary_ids(&views, dictionary.id_type.none(), &mut ids.into_iter()).remove(0);
		encoded[*col_pos] = dictionary_id(field.name(), ids);
	}

	Ok(Some(batch(encoded)?))
}

pub(crate) fn entry_ids(
	view: &ColumnView<'_>,
	dictionary: &Dictionary,
) -> Result<Option<Vec<DictionaryEntryId>>, ValueError> {
	let ViewData::DictionaryId {
		container,
		..
	} = view.data
	else {
		return Ok(None);
	};
	dictionary_array::iter(container)
		.enumerate()
		.map(|(row, id)| match view.is_defined(row) {
			true => DictionaryEntryId::from_u128(id.to_u128(), dictionary.id_type.clone()),
			false => Ok(dictionary.id_type.none()),
		})
		.collect::<Result<Vec<_>, ValueError>>()
		.map(Some)
}

pub(crate) fn value_sort_runs<T: Intern + ?Sized>(
	txn: &mut T,
	sort: &[ViewSortKey],
	columns: &RecordBatch,
) -> Result<Vec<SortRun>, ValueError> {
	let mut decoded: Option<Vec<(FieldRef, ArrayRef)>> = None;
	for key in sort {
		let index = key.column.0 as usize;
		let field = columns.schema_ref().field(index);
		let ViewData::DictionaryId {
			dictionary_id: Some(id),
			..
		} = ColumnView::try_from((columns.column(index), field))?.data
		else {
			continue;
		};
		let dictionary = txn.dictionary(id)?.ok_or_else(|| {
			ValueError::from(FlowSinkError::DictionaryNotFound {
				dictionary_id: format!("{:?}", id),
				column: field.name().clone(),
			})
		})?;
		let pairs = decoded.get_or_insert_with(|| pairs(columns));
		let (field, array) = &pairs[index];
		pairs[index] = decode_dictionary_ids(field, array, dictionary.value_type.clone(), |ids| {
			txn.resolve(&dictionary, ids)
		})?;
	}
	match decoded {
		Some(pairs) => sort_runs(sort, &batch(pairs)?),
		None => sort_runs(sort, columns),
	}
}

pub(crate) fn pairs(columns: &RecordBatch) -> Vec<(FieldRef, ArrayRef)> {
	columns.schema_ref().fields().iter().cloned().zip(columns.columns().iter().cloned()).collect()
}
