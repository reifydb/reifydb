// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{
		change::CatalogTrackPrimaryKeyChangeOperations,
		id::{column::ColumnId, index::PrimaryKeyId},
		key::PrimaryKey,
		object::ObjectId,
		storage::StorageId,
	},
	key::{
		any::TaggedKey,
		catalog::{index::PrimaryKeyKey, object::ColumnPropertyKey},
		column::{ColumnKey, ColumnSequenceKey, ColumnsKey},
		partition::PartitionKey,
		row::meta::RowSequenceKey,
	},
	return_internal_error,
};
use reifydb_transaction::{multi::RangeScope, transaction::admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::column::shape::object_column};

pub(crate) fn drop_object_catalog_metadata(
	txn: &mut AdminTransaction,
	storage: StorageId,
	pk_id: Option<PrimaryKeyId>,
) -> Result<(), ValueError> {
	CatalogStore::drop_eviction(txn, storage)?;
	let range = ColumnKey::full_scan(storage);
	let mut stream = txn.range(range, RangeScope::All, 1024)?;
	let mut col_entries = Vec::new();
	for entry in stream.by_ref() {
		let entry = entry?;
		let col_id = object_column::get_id(EncodedCatalogRow::view(&entry.bytes));
		let TaggedKey::Column(col_key) = entry.key else {
			return_internal_error!("column scan yielded a key that is not a ColumnKey");
		};
		col_entries.push((col_key, ColumnId(col_id)));
	}
	drop(stream);

	for (col_key, col_id) in &col_entries {
		let policy_range = ColumnPropertyKey::full_scan(*col_id);
		let mut policy_stream = txn.range(policy_range, RangeScope::All, 1024)?;
		let mut policy_keys = Vec::new();
		for entry in policy_stream.by_ref() {
			let TaggedKey::ColumnProperty(key) = entry?.key else {
				return_internal_error!(
					"column property scan yielded a key that is not a ColumnPropertyKey"
				);
			};
			policy_keys.push(key);
		}
		drop(policy_stream);
		for pk in policy_keys {
			txn.remove(vec![(pk.clone().into(), None)])?;
		}

		txn.remove(vec![(ColumnSequenceKey::new(storage, *col_id).into(), None)])?;

		txn.remove(vec![(ColumnsKey::new(*col_id).into(), None)])?;

		txn.remove(vec![(col_key.clone().into(), None)])?;
	}

	if let Some(pk_id) = pk_id {
		txn.track_primary_key_deleted(
			ObjectId::from(storage),
			PrimaryKey {
				id: pk_id,
				columns: Vec::new(),
			},
		)?;
		txn.remove(vec![(PrimaryKeyKey::new(pk_id).into(), None)])?;
	}

	txn.remove(vec![(RowSequenceKey::new(storage).into(), None)])?;

	Ok(())
}

pub(crate) fn drop_object_partitions(txn: &mut AdminTransaction, storage: StorageId) -> Result<(), ValueError> {
	let mut partition_stream =
		txn.range(PartitionKey::full_scan(ObjectId::from(storage)), RangeScope::All, 1024)?;
	let mut partition_keys = Vec::new();
	for entry in partition_stream.by_ref() {
		let TaggedKey::Partition(key) = entry?.key else {
			return_internal_error!("partition scan yielded a key that is not a PartitionKey");
		};
		partition_keys.push(key);
	}
	drop(partition_stream);
	for key in partition_keys {
		txn.remove(vec![(key.clone().into(), None)])?;
	}

	Ok(())
}
