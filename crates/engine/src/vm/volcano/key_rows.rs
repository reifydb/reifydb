// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{encoded::EncodedKey, serializer::KeySerializer};
use reifydb_core::value::column::key::extend_key;
use reifydb_value::{
	error::ValueError,
	value::{Value, column_view::ColumnView},
};

pub(crate) fn distinct_keys(views: &[ColumnView<'_>], rows: usize) -> Result<Vec<EncodedKey>, ValueError> {
	(0..rows).map(|row| row_key(views.iter(), row).map(|(key, _)| key)).collect()
}

pub(crate) fn join_keys(
	views: &[ColumnView<'_>],
	key_indices: &[usize],
	rows: usize,
) -> Result<Vec<Option<EncodedKey>>, ValueError> {
	(0..rows)
		.map(|row| {
			let (key, has_none) = row_key(key_indices.iter().map(|&index| &views[index]), row)?;
			Ok((!has_none).then_some(key))
		})
		.collect()
}

fn row_key<'v, 'a: 'v>(
	views: impl Iterator<Item = &'v ColumnView<'a>>,
	row: usize,
) -> Result<(EncodedKey, bool), ValueError> {
	let mut key = KeySerializer::new();
	let mut has_none = false;
	for view in views {
		let value = view.get_value(row);
		has_none |= matches!(value, Value::None { .. });
		extend_key(&mut key, &value, &view.base_type())?;
	}
	Ok((key.finish(), has_none))
}
