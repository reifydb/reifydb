// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::RecordBatch;
use reifydb_value::{
	error::ValueError,
	value::{column_view::ColumnView, system_columns::sumtype_tag_index},
};

use crate::{
	error::CoreError,
	value::column::view::group_by::{GroupKeyDict, GroupRows, group_rows},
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
