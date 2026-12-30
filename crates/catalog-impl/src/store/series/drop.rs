// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::buffer::SeriesId,
	key::{
		any::TaggedKey,
		namespace::NamespaceSeriesKey,
		series::{SeriesKey, SeriesPartitionMetadataKey},
	},
};
use reifydb_transaction_api::{
	multi::RangeScope,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::object::drop::{drop_object_catalog_metadata, drop_object_partitions},
};

impl CatalogStore {
	pub(crate) fn drop_series(txn: &mut AdminTransaction, series: SeriesId) -> Result<(), ValueError> {
		let pk_id = if let Some(series_def) = Self::find_series(&mut Transaction::Admin(&mut *txn), series)? {
			txn.remove(vec![(NamespaceSeriesKey::new(series_def.namespace, series).into(), None)])?;
			series_def.primary_key.as_ref().map(|pk| pk.id)
		} else {
			None
		};

		drop_object_catalog_metadata(txn, series.into(), pk_id)?;
		drop_object_partitions(txn, series.into())?;

		Self::drop_series_partition_metadata(txn, series)?;

		txn.remove(vec![(SeriesKey::new(series).into(), None)])?;

		Ok(())
	}

	fn drop_series_partition_metadata(txn: &mut AdminTransaction, series: SeriesId) -> Result<(), ValueError> {
		let mut keys: Vec<SeriesPartitionMetadataKey> = Vec::new();
		{
			let stream = txn.range(SeriesPartitionMetadataKey::full_scan(series), RangeScope::All, 1024)?;
			for entry in stream {
				let entry = entry?;
				if let TaggedKey::SeriesPartitionMetadata(k) = entry.key {
					keys.push(k);
				}
			}
		}
		for key in keys {
			txn.remove(vec![(key.clone().into(), None)])?;
		}
		Ok(())
	}
}
