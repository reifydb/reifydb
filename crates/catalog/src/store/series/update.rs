// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{
		id::buffer::SeriesId,
		series::{SeriesPartitionMetadata, encode_series_partition_metadata},
	},
	key::series::SeriesPartitionMetadataKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn update_series_metadata_txn(
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		updates: Vec<(Partition, SeriesPartitionMetadata)>,
	) -> Result<(), ValueError> {
		let entries = updates
			.into_iter()
			.map(|(partition, metadata)| {
				(
					SeriesPartitionMetadataKey::new(series_id, partition).into(),
					encode_series_partition_metadata(&metadata).into_bytes(),
				)
			})
			.collect();
		txn.set(entries)
	}
}
