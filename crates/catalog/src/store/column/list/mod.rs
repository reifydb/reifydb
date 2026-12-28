// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		column::Column,
		id::{column::ColumnId, object::NamespaceId},
		object::ObjectId,
		property::ColumnProperty,
	},
	internal_err,
	key::{
		catalog::object::ColumnPropertyKey,
		column::{ColumnKey, ColumnsKey},
	},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::column::shape::{column, object_column},
};

const LOADED_PER_COLUMN_MAX: usize = 4;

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
		let ids = Self::list_column_ids(rx, object.into())?;
		ids.into_iter().map(|id| Self::get_column(rx, id)).collect()
	}

	pub(crate) fn load_columns(
		rx: &mut Transaction<'_>,
		object: impl Into<ObjectId>,
	) -> Result<Vec<Column>, ValueError> {
		let ids = Self::list_column_ids(rx, object.into())?;
		let (Some(first), Some(last)) = (ids.first().copied(), ids.last().copied()) else {
			return Ok(Vec::new());
		};
		if (last.0 - first.0) as usize / LOADED_PER_COLUMN_MAX >= ids.len() {
			return ids.into_iter().map(|id| Self::get_column(rx, id)).collect();
		}
		let mut properties: HashMap<ColumnId, Vec<ColumnProperty>> = HashMap::new();
		for property in Self::read_column_properties(rx, ColumnPropertyKey::between(first, last))? {
			properties.entry(property.column).or_default().push(property);
		}
		let mut columns = Vec::with_capacity(ids.len());
		for entry in rx.range(ColumnsKey::between(first, last), RangeScope::All, 1024)? {
			let bytes = EncodedCatalogRow::from(entry?.bytes);
			let id = ColumnId(column::get_id(&bytes));
			if ids.binary_search(&id).is_ok() {
				columns.push(Self::read_column(&bytes, properties.remove(&id).unwrap_or_default()));
			}
		}
		if columns.len() != ids.len() {
			return internal_err!("the catalog lists {} columns but holds {}", ids.len(), columns.len());
		}
		columns.sort_by_key(|column| column.id);
		Ok(columns)
	}

	fn list_column_ids(rx: &mut Transaction<'_>, object: ObjectId) -> Result<Vec<ColumnId>, ValueError> {
		let mut ids = Vec::new();
		for entry in rx.range(ColumnKey::full_scan(object), RangeScope::All, 1024)? {
			ids.push(ColumnId(object_column::get_id(&EncodedCatalogRow::from(entry?.bytes))));
		}
		ids.sort();
		Ok(ids)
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
