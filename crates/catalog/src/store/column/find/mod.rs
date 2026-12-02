// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{column::Column, id::column::ColumnId, object::ObjectId},
	key::column::ColumnKey,
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::column::shape::object_column};

impl CatalogStore {
	pub(crate) fn find_column_by_name(
		rx: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
		column_name: &str,
	) -> Result<Option<Column>, ValueError> {
		let mut stream = rx.range(ColumnKey::full_scan(object), RangeScope::All, 1024)?;

		let mut found_id = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::try_from(multi.bytes)?;
			let column = ColumnId(object_column::get_id(&bytes));
			let name = object_column::get_name(&bytes);

			if name == column_name {
				found_id = Some(column);
				break;
			}
		}

		drop(stream);

		if let Some(id) = found_id {
			Ok(Some(Self::get_column(rx, id)?))
		} else {
			Ok(None)
		}
	}
}

#[cfg(test)]
pub mod tests;
