// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, shape::id::RowShapeId};
use reifydb_model::{
	interface::catalog::{
		id::object::{NamespaceId, TableId},
		partition::decode_partition_by,
		table::Table,
	},
	internal_err,
	key::{any::TaggedKey, catalog::object::TableKey, namespace::NamespaceTableKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::table::{
		decode_table_time,
		shape::{table, table_namespace},
	},
};

impl CatalogStore {
	pub(crate) fn find_table(rx: &mut Transaction<'_>, table: TableId) -> Result<Option<Table>, ValueError> {
		let Some(multi) = rx.get(&[TableKey::new(table).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::from(multi.bytes);
		let id = table;
		let namespace = NamespaceId(table::get_namespace(&bytes));
		let name = table::get_name(&bytes).to_string();
		let partition_by_str = table::get_partition_by(&bytes);
		let partition_by = decode_partition_by(partition_by_str)?;
		Ok(Some(Table {
			id,
			name,
			namespace,
			columns: Self::list_columns(rx, id)?,
			row_shape: RowShapeId(table::get_row_shape(&bytes)),
			primary_key: Self::find_primary_key(rx, id)?,
			partition_by,
			time: decode_table_time(&bytes)?,
		}))
	}

	pub(crate) fn find_table_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Table>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceTableKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_table = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let table_name = table_namespace::get_name(bytes);
			if name == table_name {
				let TaggedKey::NamespaceTable(key) = &multi.key else {
					return internal_err!(
						"table name link holds a key of another kind: {:?}",
						multi.key
					);
				};
				found_table = Some(key.table);
				break;
			}
		}

		drop(stream);

		let Some(table) = found_table else {
			return Ok(None);
		};

		Ok(Some(Self::get_table(rx, table)?))
	}
}

#[cfg(test)]
pub mod tests;
