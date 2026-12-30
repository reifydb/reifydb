// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{bytes::EncodedBytes, pod::EncodedPodRow};
use reifydb_model::{
	interface::catalog::{
		id::buffer::SeriesId,
		series::{SeriesPartitionMetadata, decode_series_partition_metadata, encode_series_partition_metadata},
	},
	key::series::SeriesPartitionMetadataKey,
};
use reifydb_transaction_api::{
	multi::transaction::write::merge::{Merge, Merged},
	transaction::Transaction,
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn merge_series_metadata<F>(
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		changes: Vec<(Partition, F)>,
	) -> Result<(), ValueError>
	where
		F: Fn(Option<SeriesPartitionMetadata>) -> Option<SeriesPartitionMetadata> + Send + Sync + 'static,
	{
		let entries = changes
			.into_iter()
			.map(|(partition, change)| {
				let merge: Merge = Arc::new(move |row: Option<&EncodedBytes>| {
					let newest = row
						.map(|row| decode_series_partition_metadata(EncodedPodRow::view(row)))
						.transpose()?;
					Ok(change(newest).map_or(Merged::Conflict, |metadata| {
						Merged::Set(encode_series_partition_metadata(&metadata).into_bytes())
					}))
				});
				(SeriesPartitionMetadataKey::new(series_id, partition).into(), merge)
			})
			.collect();
		txn.merge(entries)
	}
}
