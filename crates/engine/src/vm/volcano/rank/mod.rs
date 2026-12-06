// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt8Array, UInt32Array, types::UInt8Type};
use arrow_ord::sort::{SortColumn, SortOptions, lexsort_to_indices};
use reifydb_core::{internal_error, sort::SortDirection, value::batch::batch_with};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		container::{
			decimal_array::decimal_at,
			dictionary_array,
			temporal_array::{dates, datetimes, durations, times},
			uuid_array::{identity_ids, uuid4s, uuid7s},
			wide_int_array::wide_at,
		},
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		value_type::field::from_field,
	},
};

use crate::vm::services::Services;

pub(crate) fn enum_name_ranks(
	batch: &RecordBatch,
	services: &Arc<Services>,
	rx: &mut Transaction<'_>,
) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let Some(id) = from_field(field)?.sumtype else {
			columns.push((field.clone(), array.clone()));
			continue;
		};
		let sumtype = services.catalog.get_sumtype(rx, id)?;
		let mut names: Vec<(&str, u8)> =
			sumtype.variants.iter().map(|variant| (variant.name.as_str(), variant.tag)).collect();
		names.sort();
		let mut rank = [0u8; 256];
		for (index, (_, tag)) in names.iter().enumerate() {
			rank[usize::from(*tag)] = index as u8;
		}
		let tags = array
			.as_any()
			.downcast_ref::<UInt8Array>()
			.ok_or_else(|| internal_error!("sumtype tag column {} is not uint64", field.name()))?;
		let ranked: ArrayRef = Arc::new(tags.unary::<_, UInt8Type>(|tag| rank[usize::from(tag)]));
		columns.push((field.clone(), ranked));
	}
	batch_with(&schema, columns, batch.num_rows())
}

pub(crate) fn rank_rows(
	keys: &[(ColumnView<'_>, SortDirection)],
	row_count: usize,
	limit: Option<usize>,
) -> Result<Vec<usize>, ValueError> {
	match sort_columns(keys, row_count) {
		Some(columns) => {
			let indices = lexsort_to_indices(&columns, limit)
				.map_err(|e| internal_error!("Failed to rank sort keys: {}", e))?;
			Ok(indices.values().iter().map(|&index| index as usize).collect())
		}
		None => Ok(compare_rank(keys, row_count, limit)),
	}
}

fn sort_columns(keys: &[(ColumnView<'_>, SortDirection)], row_count: usize) -> Option<Vec<SortColumn>> {
	let row_count = u32::try_from(row_count).ok()?;
	if keys.iter().any(|(data, _)| ranks_by_value(data)) {
		return None;
	}
	let mut columns: Vec<SortColumn> = keys
		.iter()
		.map(|(data, direction)| SortColumn {
			values: data.array().slice(0, data.len()),
			options: Some(options(direction)),
		})
		.collect();
	columns.push(SortColumn {
		values: Arc::new(UInt32Array::from_iter_values(0..row_count)),
		options: Some(options(&SortDirection::Asc)),
	});
	Some(columns)
}

fn options(direction: &SortDirection) -> SortOptions {
	let descending = matches!(direction, SortDirection::Desc);
	SortOptions {
		descending,
		nulls_first: descending,
	}
}

fn ranks_by_value(data: &ColumnView<'_>) -> bool {
	matches!(data.data, ViewData::DictionaryId { .. })
}

type Comparator<'a> = Box<dyn Fn(usize, usize) -> Ordering + 'a>;

fn compare_rank(keys: &[(ColumnView<'_>, SortDirection)], row_count: usize, limit: Option<usize>) -> Vec<usize> {
	let comparators: Vec<(Comparator<'_>, &SortDirection)> =
		keys.iter().map(|(data, direction)| (comparator(data), direction)).collect();
	let mut indices: Vec<usize> = (0..row_count).collect();
	indices.sort_by(|&left, &right| compare_rows(&comparators, left, right));
	if let Some(limit) = limit {
		indices.truncate(limit);
	}
	indices
}

fn compare_rows(comparators: &[(Comparator<'_>, &SortDirection)], left: usize, right: usize) -> Ordering {
	for (compare, direction) in comparators {
		let ordering = compare(left, right);
		let ordering = match direction {
			SortDirection::Asc => ordering,
			SortDirection::Desc => ordering.reverse(),
		};
		if ordering != Ordering::Equal {
			return ordering;
		}
	}
	Ordering::Equal
}

fn comparator<'a>(data: &'a ColumnView<'a>) -> Comparator<'a> {
	match &data.data {
		ViewData::Bool(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Float32(a) => by(data, move |i| OrderedF32::try_from(a.value(i)).ok()),
		ViewData::Float64(a) => by(data, move |i| OrderedF64::try_from(a.value(i)).ok()),
		ViewData::Int1(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Int16(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Int32(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Int64(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Int128(a) => by(data, move |i| wide_at::<i128>(a, i)),
		ViewData::Uint1(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Uint16(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Uint32(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Uint64(a) => by(data, move |i| Some(a.value(i))),
		ViewData::Uint128(a) => by(data, move |i| wide_at::<u128>(a, i)),
		ViewData::Utf8 {
			container,
			..
		}
		| ViewData::Enum {
			container,
			..
		} => by(data, move |i| Some(container.value(i))),
		ViewData::Blob {
			container,
			..
		} => by(data, move |i| Some(container.value(i))),
		ViewData::Date(a) => {
			let values = dates(a);
			by(data, move |i| values.get(i))
		}
		ViewData::DateTime(a) => {
			let values = datetimes(a);
			by(data, move |i| values.get(i))
		}
		ViewData::Time(a) => {
			let values = times(a);
			by(data, move |i| values.get(i))
		}
		ViewData::Duration(a) => {
			let values = durations(a);
			by(data, move |i| values.get(i))
		}
		ViewData::IdentityId(a) => {
			let values = identity_ids(a);
			by(data, move |i| values.get(i))
		}
		ViewData::Uuid4(a) => {
			let values = uuid4s(a);
			by(data, move |i| values.get(i))
		}
		ViewData::Uuid7(a) => {
			let values = uuid7s(a);
			by(data, move |i| values.get(i))
		}
		ViewData::Decimal(d) => by(data, move |i| decimal_at(d, i)),
		ViewData::DictionaryId {
			container,
			..
		} => by(data, move |i| dictionary_array::get(container, i).map(|id| id.to_u128())),
		ViewData::Any {
			..
		}
		| ViewData::Digest {
			..
		}
		| ViewData::None {
			..
		} => Box::new(move |left, right| data.get_value(left).cmp(&data.get_value(right))),
	}
}

fn by<'a, T: Ord>(data: &'a ColumnView<'a>, get: impl Fn(usize) -> Option<T> + 'a) -> Comparator<'a> {
	let present = move |i: usize| {
		if data.none_at(i) {
			None
		} else {
			get(i)
		}
	};
	Box::new(move |left, right| match (present(left), present(right)) {
		(None, None) => Ordering::Equal,
		(None, Some(_)) => Ordering::Greater,
		(Some(_), None) => Ordering::Less,
		(Some(left), Some(right)) => left.cmp(&right),
	})
}

#[cfg(test)]
mod tests;
