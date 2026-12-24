// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{column::Column, key::PrimaryKey},
	key::{any::TaggedKey, catalog::index::PrimaryKeyKey},
};
use reifydb_transaction::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::primary_key::shape::{deserialize_column_ids, primary_key},
};

pub struct PrimaryKeyInfo {
	pub def: PrimaryKey,
	pub object_id: u64,
}

impl CatalogStore {
	pub(crate) fn list_primary_keys(rx: &mut Transaction<'_>) -> Result<Vec<PrimaryKeyInfo>, ValueError> {
		let mut result = Vec::new();

		let primary_key_range = PrimaryKeyKey::full_scan();

		let mut entries = Vec::new();
		{
			let stream = rx.range(primary_key_range, RangeScope::All, 1024)?;
			for entry in stream {
				entries.push(entry?);
			}
		}

		for entry in entries {
			if let TaggedKey::PrimaryKey(pk_key) = &entry.key {
				let object_id = primary_key::get_source(EncodedCatalogRow::view(&entry.bytes));

				let column_ids_blob =
					primary_key::get_column_ids(EncodedCatalogRow::view(&entry.bytes));
				let column_ids = deserialize_column_ids(&column_ids_blob);

				let mut columns = Vec::new();
				for column_id in column_ids {
					let column = Self::get_column(rx, column_id)?;
					columns.push(Column {
						id: column.id,
						name: column.name,
						constraint: column.constraint,
						properties: column.properties,
						index: column.index,
						auto_increment: column.auto_increment,
						dictionary_id: None,
					});
				}

				let pk_def = PrimaryKey {
					id: pk_key.primary_key,
					columns,
				};

				result.push(PrimaryKeyInfo {
					def: pk_def,
					object_id,
				});
			}
		}

		Ok(result)
	}

	pub(crate) fn list_primary_key_columns(rx: &mut Transaction<'_>) -> Result<Vec<(u64, u64, usize)>, ValueError> {
		let mut result = Vec::new();

		let primary_key_range = PrimaryKeyKey::full_scan();

		let stream = rx.range(primary_key_range, RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;

			if let TaggedKey::PrimaryKey(pk_key) = &entry.key {
				let column_ids_blob =
					primary_key::get_column_ids(EncodedCatalogRow::view(&entry.bytes));
				let column_ids = deserialize_column_ids(&column_ids_blob);

				for (ordinal, column_id) in column_ids.iter().enumerate() {
					result.push((pk_key.primary_key.0, column_id.0, ordinal));
				}
			}
		}

		Ok(result)
	}
}
