// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		id::column::{ColumnId, ColumnPropertyId},
		property::{ColumnProperty, ColumnPropertyKind},
	},
	key::{bound::TaggedKeyBoundRange, catalog::object::ColumnPropertyKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::column_property::shape::column_property};

impl CatalogStore {
	pub(crate) fn list_column_properties(
		rx: &mut Transaction<'_>,
		column: ColumnId,
	) -> Result<Vec<ColumnProperty>, ValueError> {
		Self::read_column_properties(rx, ColumnPropertyKey::full_scan(column))
	}

	pub(crate) fn read_column_properties(
		rx: &mut Transaction<'_>,
		range: TaggedKeyBoundRange,
	) -> Result<Vec<ColumnProperty>, ValueError> {
		let stream = rx.range(range, RangeScope::All, 1024)?;
		let mut result = Vec::new();

		for entry in stream {
			let multi = entry?;
			let bytes = EncodedCatalogRow::from(multi.bytes);
			let id = ColumnPropertyId(column_property::get_id(&bytes));
			let column = ColumnId(column_property::get_column(&bytes));

			let property = ColumnPropertyKind::from_u8(
				column_property::get_policy(&bytes),
				column_property::get_value(&bytes),
			);

			result.push(ColumnProperty {
				id,
				column,
				property,
			});
		}

		Ok(result)
	}

	pub(crate) fn list_column_properties_all(rx: &mut Transaction<'_>) -> Result<Vec<ColumnProperty>, ValueError> {
		let mut result = Vec::new();

		let columns = CatalogStore::list_columns_all(rx)?;

		for info in columns {
			let policies = CatalogStore::list_column_properties(rx, info.column.id)?;
			result.extend(policies);
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;
