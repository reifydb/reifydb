// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod cast;

use std::collections::HashMap;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape};
use reifydb_core::{
	interface::catalog::{column::Column, object::ObjectId, series::SeriesKey},
	internal_error,
	value::column::{
		dictionary::{gather_dictionary_values, scatter_dictionary_ids},
		factory::{self},
	},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	util::kernel::picked,
	value::{
		column_view::ColumnView,
		constraint::Constraint,
		dictionary::DictionaryId,
		sumtype::SumTypeId,
		system_columns::user_columns,
		value_type::{
			ValueType,
			field::{FieldType, named},
		},
	},
};

use super::coerce::InputFragments;
use crate::{transaction::operation::dictionary::DictionaryOperations, vm::volcano::query::QueryContext};

pub(crate) struct ColumnPipeline<'a> {
	pub(crate) columns: &'a [Column],
	pub(crate) sequences: Option<ObjectId>,
	pub(crate) series_key: Option<&'a SeriesKey>,
	pub(crate) fragments: &'a InputFragments,
	pub(crate) context: &'a QueryContext,
	pub(crate) variant_tags: &'a HashMap<SumTypeId, Vec<u8>>,
}

pub(crate) fn sumtype_variant_tags(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	columns: &[Column],
) -> Result<HashMap<SumTypeId, Vec<u8>>, ValueError> {
	let mut tags = HashMap::new();
	for column in columns {
		if let Some(Constraint::SumType(id)) = column.constraint.constraint()
			&& !tags.contains_key(id)
		{
			tags.insert(
				*id,
				catalog.get_sumtype(txn, *id)?.variants.iter().map(|variant| variant.tag).collect(),
			);
		}
	}
	Ok(tags)
}

pub(crate) struct Failure {
	row: usize,
	rank: usize,
	error: ValueError,
}

impl Failure {
	pub(crate) fn before_columns(row: usize, error: ValueError) -> Self {
		Self {
			row,
			rank: 0,
			error,
		}
	}

	pub(crate) fn after_columns(pipeline: &ColumnPipeline<'_>, row: usize, error: ValueError) -> Self {
		Self {
			row,
			rank: pipeline.columns.len() + 1,
			error,
		}
	}

	pub(crate) fn after_key(pipeline: &ColumnPipeline<'_>, row: usize, error: ValueError) -> Self {
		Self {
			row,
			rank: pipeline.columns.len() + 2,
			error,
		}
	}

	pub(crate) fn earliest(failures: impl IntoIterator<Item = Option<Failure>>) -> Option<Failure> {
		failures.into_iter().flatten().min_by_key(|failure| (failure.row, failure.rank))
	}
}

pub(crate) struct CastColumns {
	columns: Vec<(FieldRef, ArrayRef)>,
	fills: Vec<(usize, Vec<usize>)>,
	rows: usize,
}

impl CastColumns {
	pub(crate) fn new(columns: Vec<(FieldRef, ArrayRef)>, rows: usize) -> Self {
		Self {
			columns,
			fills: Vec::new(),
			rows,
		}
	}

	pub(crate) fn with_fills(
		columns: Vec<(FieldRef, ArrayRef)>,
		fills: Vec<(usize, Vec<usize>)>,
		rows: usize,
	) -> Self {
		Self {
			columns,
			fills,
			rows,
		}
	}

	pub(crate) fn rows(&self) -> usize {
		self.rows
	}

	pub(crate) fn view(&self, index: usize) -> Result<ColumnView<'_>, ValueError> {
		ColumnView::try_from(&self.columns[index])
	}

	pub(crate) fn write<B: RowBuilder>(&self, shape: &RowShape, rows: &mut [B]) -> Result<(), ValueError> {
		let views = self.columns.iter().map(ColumnView::try_from).collect::<Result<Vec<_>, ValueError>>()?;
		shape.write_columns(rows, &views)
	}
}

pub(crate) fn fill_sequences(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	columns: &[Column],
	object: ObjectId,
	casts: &mut [CastColumns],
) -> Result<(), ValueError> {
	let mut indices: Vec<usize> =
		casts.iter().flat_map(|cast| cast.fills.iter().map(|(index, _)| *index)).collect();
	indices.sort_unstable();
	indices.dedup();
	for index in indices {
		let column = &columns[index];
		let count: usize = casts
			.iter()
			.flat_map(|cast| cast.fills.iter().filter(|(filled, _)| *filled == index))
			.map(|(_, rows)| rows.len())
			.sum();
		let (_, sequence) = catalog.column_sequence_next_values(txn, object, column.id, count as u64)?;
		let mut next = 0;
		for cast in casts.iter_mut() {
			let Some((_, filled)) = cast.fills.iter().find(|(filled, _)| *filled == index) else {
				continue;
			};
			let mut fill = filled.iter().peekable();
			let pairs: Vec<(usize, usize)> = (0..cast.rows)
				.map(|row| match fill.next_if_eq(&&row) {
					Some(_) => {
						next += 1;
						(1, next - 1)
					}
					None => (0, row),
				})
				.collect();
			let array = picked(&[cast.columns[index].1.as_ref(), sequence.as_ref()], &pairs);
			let target = column.constraint.get_type();
			let value_type = match target.is_option() || array.null_count() > 0 {
				true => ValueType::Option(Box::new(target.inner_type().clone())),
				false => target,
			};
			cast.columns[index] = named(
				&column.name,
				FieldType {
					value_type: Some(value_type),
					..FieldType::default()
				},
				array,
			);
		}
	}
	Ok(())
}

pub(crate) fn input_views<'a>(
	batch: &'a RecordBatch,
	columns: &[Column],
) -> Result<Vec<Option<ColumnView<'a>>>, ValueError> {
	let views: Vec<ColumnView<'a>> = user_columns(batch)
		.map(|(field, array)| ColumnView::try_from((array, field.as_ref())))
		.collect::<Result<_, ValueError>>()?;
	let mut by_name: HashMap<&str, usize> = HashMap::new();
	for (index, view) in views.iter().enumerate() {
		by_name.insert(view.field.name().as_str(), index);
	}
	Ok(columns.iter().map(|column| by_name.get(column.name.as_str()).map(|&index| views[index].clone())).collect())
}

pub(crate) fn intern_dictionary_columns(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	columns: &[Column],
	series_key: Option<&SeriesKey>,
	batches: &mut [CastColumns],
) -> Result<(), ValueError> {
	if batches.iter().all(|batch| batch.rows == 0) {
		return Ok(());
	}
	let mut dictionaries: Vec<(DictionaryId, Vec<usize>)> = Vec::new();
	for (index, column) in columns.iter().enumerate() {
		let Some(dictionary_id) = column.dictionary_id else {
			continue;
		};
		if series_key.is_some_and(|key| key.column() == column.name) {
			continue;
		}
		match dictionaries.iter_mut().find(|(id, _)| *id == dictionary_id) {
			Some((_, indices)) => indices.push(index),
			None => dictionaries.push((dictionary_id, vec![index])),
		}
	}

	for (dictionary_id, indices) in dictionaries {
		let dictionary = catalog.find_dictionary(txn, dictionary_id)?.ok_or_else(|| {
			internal_error!(
				"Dictionary {:?} not found for column {}",
				dictionary_id,
				columns[indices[0]].name
			)
		})?;

		let none = dictionary.id_type.none();
		let mut values = Vec::new();
		for batch in batches.iter() {
			let views = indices
				.iter()
				.map(|&index| batch.view(index))
				.collect::<Result<Vec<_>, ValueError>>()?;
			gather_dictionary_values(&views, &mut values);
		}

		let mut ids = txn.intern_values(&dictionary, values)?.into_iter();
		for batch in batches.iter_mut() {
			let scattered = {
				let views = indices
					.iter()
					.map(|&index| batch.view(index))
					.collect::<Result<Vec<_>, ValueError>>()?;
				scatter_dictionary_ids(&views, none, &mut ids)
			};
			for (&index, ids) in indices.iter().zip(scattered) {
				batch.columns[index] = factory::dictionary_id(&columns[index].name, ids);
			}
		}
	}
	Ok(())
}

#[cfg(test)]
mod tests;
