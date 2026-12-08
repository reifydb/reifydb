// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BinaryHeap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, UInt8Array, types::UInt8Type};
use reifydb_codec::key::{encoded::EncodedKey, serializer::KeySerializer, value::extend_value_with_direction};
use reifydb_core::{internal_error, sort::SortDirection, value::batch::batch_with};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{column_view::ColumnView, value_type::field::from_field},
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

pub(crate) fn sort_rows(keys: &[(ColumnView<'_>, SortDirection)], row_count: usize) -> Result<Vec<usize>, ValueError> {
	let encoded = (0..row_count).map(|row| sort_key(keys, row)).collect::<Result<Vec<_>, ValueError>>()?;
	let mut indices: Vec<usize> = (0..row_count).collect();
	indices.sort_by(|&left, &right| encoded[left].cmp(&encoded[right]));
	Ok(indices)
}

pub(crate) fn top_rows(
	keys: &[(ColumnView<'_>, SortDirection)],
	row_count: usize,
	limit: usize,
) -> Result<Vec<usize>, ValueError> {
	let mut best: BinaryHeap<(EncodedKey, usize)> = BinaryHeap::with_capacity(limit.min(row_count));
	for row in 0..row_count {
		let entry = (sort_key(keys, row)?, row);
		if best.len() < limit {
			best.push(entry);
		} else if let Some(mut worst) = best.peek_mut()
			&& entry < *worst
		{
			*worst = entry;
		}
	}
	Ok(best.into_sorted_vec().into_iter().map(|(_, row)| row).collect())
}

fn sort_key(keys: &[(ColumnView<'_>, SortDirection)], row: usize) -> Result<EncodedKey, ValueError> {
	let mut key = KeySerializer::new();
	for (view, direction) in keys {
		extend_value_with_direction(
			&mut key,
			&view.get_value(row),
			&view.base_type(),
			direction.clone().into(),
		)?;
	}
	Ok(key.finish())
}

#[cfg(test)]
mod tests;
