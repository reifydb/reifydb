// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod cast;

use std::{
	collections::{HashMap, HashSet},
	slice::Iter,
};

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{
	bytes::RowBuilder,
	layout::RowLayout,
	shape::RowShape,
	view::{Row, RowSlot},
};
use reifydb_core::{
	interface::catalog::{column::Column, object::ObjectId, series::SeriesKey},
	internal_error,
	partition::{BatchPartitions, partition_col_indices, partition_value},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::Constraint,
		dictionary::DictionaryId,
		partition::Partition,
		sumtype::SumTypeId,
		value_type::{
			interned::{TypeEntry, TypeRef},
			type_spec::TypeSpec,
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

#[derive(Default)]
pub(crate) struct CastRows {
	rows: Vec<Vec<Value>>,
	fills: Vec<(usize, Vec<usize>)>,
}

impl CastRows {
	pub(crate) fn len(&self) -> usize {
		self.rows.len()
	}

	pub(crate) fn is_empty(&self) -> bool {
		self.rows.is_empty()
	}

	pub(crate) fn row(&self, index: usize) -> &[Value] {
		&self.rows[index]
	}

	pub(crate) fn rows(&self) -> CastRowValues<'_> {
		CastRowValues {
			rows: self.rows.iter(),
		}
	}

	pub(crate) fn value(&self, row: usize, column: usize) -> &Value {
		&self.rows[row][column]
	}

	pub(crate) fn push(&mut self, values: Vec<Value>, filled: impl IntoIterator<Item = usize>) {
		let row = self.rows.len();
		for column in filled {
			match self.fills.iter_mut().find(|(index, _)| *index == column) {
				Some((_, rows)) => rows.push(row),
				None => self.fills.push((column, vec![row])),
			}
		}
		self.rows.push(values);
	}

	pub(crate) fn write<B: RowBuilder>(&self, shape: &RowShape, row: usize, builder: &mut B) {
		shape.set_values(builder, &self.rows[row]);
	}
}

pub(crate) fn input_slots(layout: &RowLayout, columns: &[Column]) -> Vec<Option<RowSlot>> {
	columns.iter()
		.map(|column| {
			layout.user_columns().filter(|input| input.name == column.name).last().map(|input| input.slot)
		})
		.collect()
}

pub(crate) fn input_value(row: &Row, slot: Option<RowSlot>) -> Option<Value> {
	slot.map(|slot| row.value(slot))
}

pub(crate) fn fill_sequences(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	columns: &[Column],
	object: ObjectId,
	cast: &mut CastRows,
) -> Result<(), ValueError> {
	let mut fills = cast.fills.clone();
	fills.sort_unstable_by_key(|(index, _)| *index);
	for (index, rows) in fills {
		let column = &columns[index];
		let drawn = catalog.column_sequence_next_values(txn, object, column.id, rows.len() as u64)?;
		for (next, row) in rows.into_iter().enumerate() {
			cast.rows[row][index] = drawn[next].clone();
		}
	}
	Ok(())
}

pub(crate) fn intern_dictionary_columns(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	columns: &[Column],
	series_key: Option<&SeriesKey>,
	cast: &mut CastRows,
) -> Result<(), ValueError> {
	if cast.rows.is_empty() {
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

		let mut values = Vec::new();
		for row in &cast.rows {
			for &index in &indices {
				if !matches!(row[index], Value::None { .. }) {
					values.push(row[index].clone());
				}
			}
		}

		let mut ids = txn.intern_values(&dictionary, values)?.into_iter();
		for row in cast.rows.iter_mut() {
			for &index in &indices {
				let decoded = TypeRef::of(TypeEntry::Spec(TypeSpec::bare(
					columns[index].constraint.get_type(),
				)));
				row[index] = match &row[index] {
					none @ Value::None {
						..
					} => none.clone(),
					_ => ids.next()
						.ok_or_else(|| {
							internal_error!(
								"dictionary {:?} answered fewer ids than values",
								dictionary_id
							)
						})?
						.to_value(decoded),
				};
			}
		}
	}
	Ok(())
}

pub(crate) fn row_partitions<'r>(
	columns: &[Column],
	partition_by: &[String],
	rows: impl IntoIterator<Item = &'r [Value]>,
) -> BatchPartitions {
	let indices = partition_col_indices(columns, partition_by);
	if indices.is_empty() {
		return BatchPartitions::default();
	}
	let mut seen: HashSet<Partition> = HashSet::new();
	let mut partitions = BatchPartitions::default();
	for row in rows {
		let values: Vec<Value> = indices.iter().map(|&index| partition_value(&row[index])).collect();
		let partition = Partition::of(&values);
		if seen.insert(partition) {
			partitions.distinct.push((partition, values));
		}
		partitions.rows.push(partition);
	}
	partitions
}

pub(crate) struct CastRowValues<'cast> {
	rows: Iter<'cast, Vec<Value>>,
}

impl<'cast> Iterator for CastRowValues<'cast> {
	type Item = &'cast [Value];

	fn next(&mut self) -> Option<&'cast [Value]> {
		self.rows.next().map(Vec::as_slice)
	}

	fn size_hint(&self) -> (usize, Option<usize>) {
		self.rows.size_hint()
	}
}

#[cfg(test)]
mod tests;
