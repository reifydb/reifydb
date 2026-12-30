// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, shape::id::RowShapeId};
use reifydb_model::{
	interface::catalog::{
		id::object::NamespaceId,
		partition::{PartitionColumn, decode_partition_by},
		table::Table,
	},
	key::{any::TaggedKey, catalog::object::TableKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::table::{decode_table_time, shape::table},
};

impl CatalogStore {
	pub(crate) fn list_tables(rx: &mut Transaction<'_>) -> Result<Vec<Table>, ValueError> {
		let mut result = Vec::new();

		let mut table_ids = Vec::new();
		{
			let stream = rx.range(TableKey::full_scan(), RangeScope::All, 1024)?;
			for entry in stream {
				let entry = entry?;
				if let TaggedKey::Table(table_key) = &entry.key {
					let table_id = table_key.table;
					let namespace_id = NamespaceId(table::get_namespace(EncodedCatalogRow::view(
						&entry.bytes,
					)));
					let name = table::get_name(EncodedCatalogRow::view(&entry.bytes)).to_string();
					let partition_by_str =
						table::get_partition_by(EncodedCatalogRow::view(&entry.bytes));
					let partition_by: Vec<PartitionColumn> = decode_partition_by(partition_by_str)?;
					let time = decode_table_time(EncodedCatalogRow::view(&entry.bytes))?;
					let row_shape =
						RowShapeId(table::get_row_shape(EncodedCatalogRow::view(&entry.bytes)));
					table_ids.push((table_id, namespace_id, name, partition_by, time, row_shape));
				}
			}
		}

		for (table_id, namespace_id, name, partition_by, time, row_shape) in table_ids {
			let primary_key = Self::find_primary_key(rx, table_id)?;
			let columns = Self::list_columns(rx, table_id)?;

			let table = Table {
				id: table_id,
				namespace: namespace_id,
				name,
				columns,
				row_shape,
				primary_key,
				partition_by,
				time,
			};

			result.push(table);
		}

		Ok(result)
	}
}
