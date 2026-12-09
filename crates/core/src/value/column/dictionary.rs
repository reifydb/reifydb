// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
		container::dictionary_array,
		dictionary::DictionaryEntryId,
		value_type::ValueType,
	},
};

use crate::{
	internal_err,
	value::{
		batch::{batch, select::take_rows_or_none},
		column::builder::ColumnBuilder,
	},
};

pub fn decode_dictionary_ids(
	field: &FieldRef,
	array: &ArrayRef,
	target: ValueType,
	resolve: impl FnOnce(&[DictionaryEntryId]) -> Result<Vec<Option<Value>>, ValueError>,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let view = ColumnView::try_from((array, field.as_ref()))?;
	let ViewData::DictionaryId {
		container,
		..
	} = view.data
	else {
		return internal_err!(
			"dictionary column {} holds {} instead of dictionary ids",
			field.name(),
			view.get_type()
		);
	};
	let mut distinct: Vec<DictionaryEntryId> = Vec::new();
	let mut indexes: HashMap<u128, usize> = HashMap::new();
	let mut rows: Vec<Option<usize>> = Vec::with_capacity(view.len());
	for (row, id) in dictionary_array::iter(container).enumerate() {
		if !view.is_defined(row) {
			rows.push(None);
			continue;
		}
		let index = *indexes.entry(id.to_u128()).or_insert_with(|| {
			distinct.push(id);
			distinct.len() - 1
		});
		rows.push(Some(index));
	}
	let values = match distinct.is_empty() {
		true => Vec::new(),
		false => resolve(&distinct)?,
	};
	if values.len() != distinct.len() {
		return internal_err!(
			"a dictionary batch get answered {} values for {} ids",
			values.len(),
			distinct.len()
		);
	}
	let mut found = ColumnBuilder::with_capacity(target, values.len());
	let mut slots: Vec<Option<usize>> = Vec::with_capacity(values.len());
	for value in values {
		slots.push(value.map(|value| {
			found.push_value(value);
			found.len() - 1
		}));
	}
	let picks: Vec<Option<usize>> = rows.into_iter().map(|row| row.and_then(|index| slots[index])).collect();
	let decoded = take_rows_or_none(&batch(vec![found.finish(field.name())])?, &picks)?;
	Ok((decoded.schema_ref().fields()[0].clone(), decoded.column(0).clone()))
}
