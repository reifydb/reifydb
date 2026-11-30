// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::FieldRef;
use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::{bytes::RowBuilder, shape::RowShape};
use reifydb_core::{
	error::CoreError,
	interface::{
		catalog::{column::Column, object::ObjectId, series::SeriesKey},
		evaluate::TargetColumn,
		resolved::ResolvedColumn,
	},
	internal_error,
	value::column::{
		cast::cast_column_data,
		dictionary::{gather_dictionary_values, scatter_dictionary_ids},
		factory::{self, none_typed},
		write::check_digest_write,
	},
};
use reifydb_evaluate::expression::eval::loses_scale;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	util::kernel::picked,
	value::{
		Value,
		column_view::{ColumnView, ViewData},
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

use super::coerce::{InputFragments, coerce_value_to_column_type, key_out_of_range};
use crate::{
	transaction::operation::dictionary::DictionaryOperations,
	vm::{
		services::Services,
		volcano::query::{QueryContext, eval_context_from_query},
	},
};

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

impl ColumnPipeline<'_> {
	pub(crate) fn cast_target_columns(
		&self,
		inputs: &[Option<ColumnView<'_>>],
		rows: usize,
		earliest: Option<Failure>,
	) -> Result<CastColumns, ValueError> {
		let mut best = earliest;
		let mut columns = Vec::with_capacity(self.columns.len());
		let mut fills = Vec::new();
		let key_rank = self.columns.len() + 1;
		for (index, (column, input)) in self.columns.iter().zip(inputs).enumerate() {
			let rank = index + 1;
			let key = self.series_key.filter(|key| key.column() == column.name);
			let filled = self.filled_rows(column, input.as_ref(), rows);
			match self.cast_column(column, input.as_ref(), rows, &filled)? {
				Some(cast) => {
					if let Some(key) = key
						&& let Some(failure) = key_failure(
							key,
							&ColumnView::try_from(&cast)?,
							limit(&best, key_rank, rows),
							key_rank,
						) {
						best = Some(failure);
					}
					columns.push(cast);
				}
				None => {
					columns.push(none_typed(
						&column.name,
						column.constraint.get_type().inner_type().clone(),
						rows,
					));
					let checks = Checks {
						column,
						input: input.as_ref(),
						filled: &filled,
						limit: limit(&best, rank, rows),
						key: key.map(|key| (key, limit(&best, key_rank, rows))),
					};
					match self.first_error(&checks) {
						Some((row, is_key, error)) => {
							best = Some(Failure {
								row,
								rank: if is_key {
									key_rank
								} else {
									rank
								},
								error,
							})
						}
						None if best.is_none() => {
							return Err(internal_error!(
								"column {} failed its column cast where every cell cast passes",
								column.name
							));
						}
						None => {}
					}
				}
			}
			if !filled.is_empty() {
				fills.push((index, filled));
			}
		}
		if let Some(failure) = best {
			return Err(failure.error);
		}
		Ok(CastColumns {
			columns,
			fills,
			rows,
		})
	}

	pub(crate) fn fill_sequences(
		&self,
		services: &Services,
		txn: &mut Transaction<'_>,
		casts: &mut [CastColumns],
	) -> Result<(), ValueError> {
		match self.sequences {
			Some(object) => fill_sequences(&services.catalog, txn, self.columns, object, casts),
			None => Ok(()),
		}
	}

	fn filled_rows(&self, column: &Column, input: Option<&ColumnView<'_>>, rows: usize) -> Vec<usize> {
		let generated = self.series_key.is_some_and(|key| key.column() == column.name);
		if !generated && (self.sequences.is_none() || !column.auto_increment) {
			return Vec::new();
		}
		match input {
			None => (0..rows).collect(),
			Some(view) => (0..rows).filter(|&row| view.none_at(row)).collect(),
		}
	}

	fn cast_column(
		&self,
		column: &Column,
		input: Option<&ColumnView<'_>>,
		rows: usize,
		filled: &[usize],
	) -> Result<Option<(FieldRef, ArrayRef)>, ValueError> {
		let target = column.constraint.get_type();
		let Some(input) = input else {
			if target.is_option() || filled.len() == rows {
				return Ok(Some(none_typed(&column.name, target.inner_type().clone(), rows)));
			}
			return Ok(None);
		};
		let unfilled_none =
			|view: &ColumnView<'_>, row: usize| view.none_at(row) && filled.binary_search(&row).is_err();
		if !target.is_option() && (0..rows).any(|row| unfilled_none(input, row)) {
			return Ok(None);
		}
		if let (
			ViewData::Decimal(decimals),
			ValueType::Decimal {
				scale,
				..
			},
		) = (&input.data, target.inner_type())
			&& decimals.scale().value() > scale.value()
			&& (0..rows).any(|row| !input.none_at(row) && loses_scale(&input.get_value(row), &target))
		{
			return Ok(None);
		}

		let ident = self.fragments.column(&column.name);
		let resolved = ResolvedColumn::new(ident.clone(), self.context.source.clone().unwrap(), column.clone());
		let base = eval_context_from_query(self.context);
		let mut eval_ctx = base.with_eval_empty();
		eval_ctx.target = Some(TargetColumn::Resolved(resolved));
		if check_digest_write(input, &target, || ident.clone()).is_err() {
			return Ok(None);
		}
		let Ok(cast) = cast_column_data(&eval_ctx, input, target.clone(), || ident.clone()) else {
			return Ok(None);
		};

		let view = ColumnView::try_from(&cast)?;
		if !target.is_option() && (0..rows).any(|row| unfilled_none(&view, row)) {
			return Ok(None);
		}
		match (target.inner_type(), column.constraint.constraint()) {
			(ValueType::Utf8, Some(Constraint::MaxBytes(max))) => {
				let max: usize = (*max).into();
				if (0..rows).any(|row| view.get_str(row).is_some_and(|text| text.len() > max)) {
					return Ok(None);
				}
			}
			(ValueType::Blob, Some(Constraint::MaxBytes(max))) => {
				let max: usize = (*max).into();
				if (0..rows).any(|row| view.get_bytes(row).is_some_and(|bytes| bytes.len() > max)) {
					return Ok(None);
				}
			}
			(_, Some(Constraint::SumType(_))) => {
				if (0..rows).any(|row| self.tag_out_of_range(column, &view.get_value(row)).is_some()) {
					return Ok(None);
				}
			}
			_ => {}
		}
		Ok(Some(cast))
	}

	fn tag_out_of_range(&self, column: &Column, value: &Value) -> Option<ValueError> {
		let (Some(Constraint::SumType(id)), Value::Uint1(tag)) = (column.constraint.constraint(), value) else {
			return None;
		};
		let Some(valid) = self.variant_tags.get(id) else {
			return Some(internal_error!("column {} has no variant tags for sumtype {}", column.name, id));
		};
		(!valid.contains(tag)).then(|| {
			CoreError::SumTypeTagOutOfRange {
				fragment: self.fragments.column(&column.name),
				tag: *tag,
				valid: valid.clone(),
			}
			.into()
		})
	}

	fn first_error(&self, checks: &Checks<'_, '_>) -> Option<(usize, bool, ValueError)> {
		let column = checks.column;
		let ident = self.fragments.column(&column.name);
		for row in 0..checks.limit {
			if checks.filled.binary_search(&row).is_ok() {
				continue;
			}
			let value = checks.input.map(|view| view.get_value(row)).unwrap_or_else(Value::none);
			let resolved = ResolvedColumn::new(
				ident.clone(),
				self.context.source.clone().unwrap(),
				column.clone(),
			);
			let mut value = match coerce_value_to_column_type(
				value,
				column.constraint.get_type(),
				resolved,
				self.context,
			) {
				Ok(value) => value,
				Err(error) => return Some((row, false, error)),
			};
			if let Err(mut error) = column.constraint.coerce(&mut value) {
				error.0.fragment = ident;
				return Some((row, false, error));
			}
			if let Some(error) = self.tag_out_of_range(column, &value) {
				return Some((row, false, error));
			}
			if let Some((key, key_limit)) = checks.key
				&& row < key_limit && !matches!(value, Value::None { .. })
				&& key.key_to_u64(value.clone()).is_none()
			{
				return Some((row, true, key_out_of_range(key, &value)));
			}
		}
		None
	}
}

struct Checks<'a, 'v> {
	column: &'a Column,
	input: Option<&'a ColumnView<'v>>,
	filled: &'a [usize],
	limit: usize,
	key: Option<(&'a SeriesKey, usize)>,
}

fn limit(best: &Option<Failure>, rank: usize, rows: usize) -> usize {
	match best {
		None => rows,
		Some(failure) if rank < failure.rank => failure.row + 1,
		Some(failure) => failure.row,
	}
}

fn key_failure(key: &SeriesKey, view: &ColumnView<'_>, limit: usize, rank: usize) -> Option<Failure> {
	let keys = key.keys_to_u64(view);
	(0..limit).find(|&row| keys[row].is_none() && !view.none_at(row)).map(|row| Failure {
		row,
		rank,
		error: key_out_of_range(key, &view.get_value(row)),
	})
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
