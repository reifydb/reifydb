// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::{
	bytes::RowBuilder,
	shape::{RowShape, id::RowShapeId},
	table::EncodedTableRow,
};
use reifydb_model::{
	interface::catalog::table::Table,
	internal_error,
	key::{
		any::TaggedKey,
		row::{RowKey, partitioned::PartitionedRowKey},
	},
};
use reifydb_transaction::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::error::ValueError;

use crate::{transaction::operation::table::load_stored_shape, vm::services::Services};

const RESHAPE_PAGE: usize = 1024;

pub(super) fn reshape_rows(
	services: &Services,
	txn: &mut AdminTransaction,
	pre: &Table,
	post: &Table,
) -> Result<(), ValueError> {
	let shape = services.catalog.get_or_create_table_shape(&mut Transaction::Admin(txn), post)?;
	let sources = post
		.columns
		.iter()
		.map(|column| {
			pre.columns.iter().position(|before| before.id == column.id).ok_or_else(|| {
				internal_error!(
					"Column {} of table {} did not exist before the drop",
					column.name,
					post.name
				)
			})
		})
		.collect::<Result<Vec<usize>, ValueError>>()?;

	let mut stored: HashMap<RowShapeId, RowShape> = HashMap::new();
	let mut last: Option<TaggedKey> = None;
	loop {
		let range = if pre.partition_by.is_empty() {
			RowKey::full_scan(pre.id).resume_after(last.as_ref())
		} else {
			PartitionedRowKey::full_scan(pre.id).resume_after(last.as_ref())
		};
		let page: Vec<_> =
			txn.range(range, RangeScope::All, RESHAPE_PAGE)?.collect::<Result<Vec<_>, ValueError>>()?;
		let Some(tail) = page.last() else {
			break;
		};
		last = Some(tail.key.clone());
		let exhausted = page.len() < RESHAPE_PAGE;

		let mut entries = Vec::with_capacity(page.len());
		for entry in page {
			let old = EncodedTableRow::view(&entry.bytes);
			let shape_id = old.shape_id();
			if !stored.contains_key(&shape_id) {
				let loaded = load_stored_shape(
					&services.catalog,
					&mut Transaction::Admin(txn),
					pre,
					shape_id,
				)?;
				stored.insert(shape_id, loaded);
			}
			let from = &stored[&shape_id];
			let mut row = shape.allocate_table();
			for (index, &source) in sources.iter().enumerate() {
				if source < from.field_count() {
					shape.set_value(&mut row, index, &from.get_value(&entry.bytes, source))?;
				} else {
					shape.set_none(&mut row, index);
				}
			}
			if let Some(time) = old.time() {
				row.set_time(time);
			}
			entries.push((entry.key, row.freeze_bytes()));
		}
		txn.set(entries)?;
		if exhausted {
			break;
		}
	}
	Ok(())
}
