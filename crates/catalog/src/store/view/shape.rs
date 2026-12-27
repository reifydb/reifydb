// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::catalog_shape;
use reifydb_model::{
	interface::catalog::{column::Column, view::ViewSortKey},
	internal_err,
	sort::SortDirection,
};
use reifydb_value::error::ValueError;

use crate::store::view::create::ViewSortToCreate;

catalog_shape! {
	pub(crate) view {
		id: u64,
		namespace: u64,
		name: utf8,
		kind: u8,
		primary_key: u64,
		storage_kind: u8,
		key_column: utf8,
		key_kind: u8,
		precision: u8,
		tag_id: u64,
		partition_by: utf8,
		sort: utf8,
		row_shape: u32,
	}

	pub(crate) view_namespace {
		id: u64,
		name: utf8,
	}

	pub(crate) view_ringbuffer {
		capacity: u64,
	}

	pub(crate) view_queue {
		queue: u64,
	}
}

pub(crate) fn encode_view_sort(sort: &[ViewSortKey]) -> String {
	sort.iter()
		.map(|key| {
			let dir = match key.direction {
				SortDirection::Asc => 'a',
				SortDirection::Desc => 'd',
			};
			format!("{}:{}", key.column.0, dir)
		})
		.collect::<Vec<_>>()
		.join(",")
}

pub(crate) fn parse_view_sort(encoded: &str, columns: &[Column]) -> Result<Vec<ViewSortKey>, ValueError> {
	if encoded.is_empty() {
		return Ok(Vec::new());
	}
	encoded.split(',').map(|part| parse_view_sort_key(part, columns)).collect()
}

fn parse_view_sort_key(part: &str, columns: &[Column]) -> Result<ViewSortKey, ValueError> {
	let key = part.split_once(':').and_then(|(id, direction)| {
		let id = id.parse::<u64>().ok()?;
		let column = columns.iter().find(|column| column.id.0 == id)?.id;
		let direction = match direction {
			"a" => SortDirection::Asc,
			"d" => SortDirection::Desc,
			_ => return None,
		};
		Some(ViewSortKey {
			column,
			direction,
		})
	});
	match key {
		Some(key) => Ok(key),
		None => internal_err!("the stored view sort key {part:?} names no column and direction of the view"),
	}
}

pub(crate) fn resolve_view_sort(sort: &[ViewSortToCreate], columns: &[Column]) -> Result<Vec<ViewSortKey>, ValueError> {
	sort.iter()
		.map(|key| match columns.iter().find(|column| column.name == key.column) {
			Some(column) => Ok(ViewSortKey {
				column: column.id,
				direction: key.direction.clone(),
			}),
			None => internal_err!(
				"the view sort names column {} but the view has no such column",
				key.column
			),
		})
		.collect()
}
