// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_value::{
	error::ValueError,
	value::{
		column_view::{ColumnView, ViewData},
		system_columns::{column_view, sumtype_tag_index},
		value_type::field::{from_field, to_field},
	},
};

use crate::{
	error::CoreError,
	value::{
		batch::assemble,
		column::view::group_by::{GroupKeyDict, GroupRows, group_rows},
	},
};
pub fn group_by(batch: &RecordBatch, keys: &[&str], dict: &mut GroupKeyDict) -> Result<GroupRows, ValueError> {
	let schema = batch.schema_ref();
	let mut key_views = Vec::with_capacity(keys.len());
	for &key in keys {
		let index = schema
			.fields()
			.iter()
			.position(|field| field.name() == key)
			.or_else(|| sumtype_tag_index(batch, key))
			.ok_or_else(|| {
				ValueError::from(CoreError::FrameError {
					message: format!("Column '{}' not found", key),
				})
			})?;
		key_views.push(ColumnView::try_from((batch.column(index), schema.field(index)))?);
	}
	group_rows(&key_views, batch.num_rows(), dict)
}

pub fn reattach_dictionary_ids(batch: RecordBatch, from: &RecordBatch) -> Result<RecordBatch, ValueError> {
	let schema = batch.schema();
	let mut columns = Vec::with_capacity(batch.num_columns());
	for (field, array) in schema.fields().iter().zip(batch.columns()) {
		let view = ColumnView::try_from((array, field.as_ref()))?;
		let source = match view.data {
			ViewData::DictionaryId {
				dictionary_id: None,
				..
			} => column_view(from, field.name())?,
			_ => None,
		};
		let field = match source.map(|source| source.data) {
			Some(ViewData::DictionaryId {
				dictionary_id: source_id,
				..
			}) => {
				let mut field_type = from_field(field)?;
				field_type.dictionary_id = source_id;
				Arc::new(to_field(field.name(), &field_type))
			}
			_ => field.clone(),
		};
		columns.push((field, array.clone()));
	}
	assemble(columns, schema.metadata().clone(), batch.num_rows())
}
