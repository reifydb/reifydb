// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, mem, sync::Arc};

use reifydb_catalog_api::vtable::user::UserVTableColumn;
use reifydb_codec::row::{
	layout::RowLayout,
	view::{Row, value_heap_size},
};
use reifydb_engine_api::engine::StandardEngine;
use reifydb_transaction_api::wal::commit_record_limit;
use reifydb_value::{error::ValueError, params::Params, value::Value};

pub mod accumulator;
pub mod current;
pub mod spec;
pub mod surfaces;

const BATCHES_PER_COMMIT_RECORD: u64 = 8;

pub(crate) fn split_for_commit(engine: &StandardEngine, rows: Vec<Params>) -> Vec<Vec<Params>> {
	let limit = commit_record_limit(engine.multi().commit_wal()).as_bytes() / BATCHES_PER_COMMIT_RECORD;
	split_by_bytes(rows, limit as usize)
}

pub(crate) fn split_by_bytes(rows: Vec<Params>, limit: usize) -> Vec<Vec<Params>> {
	let mut batches = Vec::new();
	let mut batch = Vec::new();
	let mut bytes = 0;
	for row in rows {
		let row_bytes = row_bytes(&row);
		if !batch.is_empty() && bytes + row_bytes > limit {
			batches.push(mem::take(&mut batch));
			bytes = 0;
		}
		bytes += row_bytes;
		batch.push(row);
	}
	if !batch.is_empty() {
		batches.push(batch);
	}
	batches
}

fn row_bytes(row: &Params) -> usize {
	let value_bytes = |value: &Value| size_of::<Value>() + value_heap_size(value);
	match row {
		Params::None => 0,
		Params::Ordinal(values) => values.iter().map(value_bytes).sum(),
		Params::Named(values) => values.values().map(value_bytes).sum(),
	}
}

pub(crate) fn surface_layout(columns: &[UserVTableColumn]) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(columns.iter().map(|column| (column.name.clone(), column.field_type())))
}

pub(crate) fn snapshot_rows(layout: &RowLayout, rows: &[Row]) -> Vec<Params> {
	rows.iter()
		.map(|row| {
			Params::Named(Arc::new(
				layout.columns()
					.iter()
					.map(|column| column.name.clone())
					.zip(layout.values(row))
					.collect::<HashMap<_, _>>(),
			))
		})
		.collect()
}
