// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		column::Column,
		id::{column::ColumnId, object::NamespaceId},
		object::ObjectId,
	},
	key::column::ColumnKey,
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::column::shape::object_column};

pub struct ColumnInfo {
	pub column: Column,
	pub ordinal: usize,
	pub object_id: ObjectId,
	pub is_view: bool,
	pub entity_kind: &'static str,
	pub entity_name: String,
	pub namespace: NamespaceId,
}

impl CatalogStore {
	pub(crate) fn list_columns(
		rx: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
	) -> Result<Vec<Column>, ValueError> {
		let object = object.into();
		let mut result = vec![];

		let mut ids = Vec::new();
		{
			let stream = rx.range(ColumnKey::full_scan(object), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				let bytes = EncodedCatalogRow::from(multi.bytes);
				ids.push(ColumnId(object_column::get_id(&bytes)));
			}
		}

		for id in ids {
			result.push(Self::get_column(rx, id)?);
		}

		result.sort_by_key(|c| c.id);

		Ok(result)
	}

	pub(crate) fn list_columns_all(rx: &mut Transaction<'_>) -> Result<Vec<ColumnInfo>, ValueError> {
		let mut result = Vec::new();

		let tables = CatalogStore::list_tables(rx)?;
		for table in tables {
			let columns = CatalogStore::list_columns(rx, table.id)?;
			for (ordinal, column) in columns.into_iter().enumerate() {
				result.push(ColumnInfo {
					column,
					ordinal,
					object_id: table.id.into(),
					is_view: false,
					entity_kind: "table",
					entity_name: table.name.clone(),
					namespace: table.namespace,
				});
			}
		}

		let views = CatalogStore::list_views_all(rx)?;
		for view in views {
			let columns = CatalogStore::list_columns(rx, view.id())?;
			for (ordinal, column) in columns.into_iter().enumerate() {
				result.push(ColumnInfo {
					column,
					ordinal,
					object_id: view.id().into(),
					is_view: true,
					entity_kind: "view",
					entity_name: view.name().to_string(),
					namespace: view.namespace(),
				});
			}
		}

		let ringbuffers = CatalogStore::list_ringbuffers(rx)?;
		for ringbuffer in ringbuffers {
			let columns = CatalogStore::list_columns(rx, ringbuffer.id)?;
			for (ordinal, column) in columns.into_iter().enumerate() {
				result.push(ColumnInfo {
					column,
					ordinal,
					object_id: ringbuffer.id.into(),
					is_view: false,
					entity_kind: "ring buffer",
					entity_name: ringbuffer.name.clone(),
					namespace: ringbuffer.namespace,
				});
			}
		}

		let series = CatalogStore::list_series(rx)?;
		for series in series {
			for (ordinal, column) in series.columns.into_iter().enumerate() {
				result.push(ColumnInfo {
					column,
					ordinal,
					object_id: series.id.into(),
					is_view: false,
					entity_kind: "series",
					entity_name: series.name.clone(),
					namespace: series.namespace,
				});
			}
		}

		let queues = CatalogStore::list_queues(rx)?;
		for queue in queues {
			for (ordinal, column) in queue.columns.into_iter().enumerate() {
				result.push(ColumnInfo {
					column,
					ordinal,
					object_id: queue.id.into(),
					is_view: false,
					entity_kind: "queue",
					entity_name: queue.name.clone(),
					namespace: queue.namespace,
				});
			}
		}

		Ok(result)
	}
}

#[cfg(test)]
pub mod tests;
