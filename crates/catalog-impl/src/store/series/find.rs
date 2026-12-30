// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, pod::EncodedPodRow, shape::id::RowShapeId};
use reifydb_model::{
	interface::catalog::{
		id::{buffer::SeriesId, object::NamespaceId},
		partition::decode_partition_by,
		series::{Series, SeriesKey, SeriesPartitionMetadata, decode_series_partition_metadata},
	},
	internal_err,
	key::{
		any::TaggedKey,
		namespace::NamespaceSeriesKey,
		series::{SeriesKey as SeriesStorageKey, SeriesPartitionMetadataKey},
	},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{partition::Partition, sumtype::SumTypeId},
};

use crate::{
	CatalogStore,
	store::series::{
		decode_series_encoding, decode_series_time,
		shape::{series, series_namespace},
	},
};

impl CatalogStore {
	pub(crate) fn find_series(rx: &mut Transaction<'_>, series_id: SeriesId) -> Result<Option<Series>, ValueError> {
		let Some(multi) = rx.get(&[SeriesStorageKey::new(series_id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::from(multi.bytes);
		let id = series_id;
		let namespace = NamespaceId(series::get_namespace(&bytes));
		let name = series::get_name(&bytes).to_string();
		let tag_raw = series::get_tag(&bytes);
		let tag = if tag_raw == 0 {
			None
		} else {
			Some(SumTypeId(tag_raw))
		};
		let key_column = series::get_key_column(&bytes).to_string();
		let key_kind_raw = series::get_key_kind(&bytes);
		let precision_raw = series::get_precision(&bytes);
		let key = SeriesKey::decode(key_kind_raw, precision_raw, key_column);
		let partition_by_str = series::get_partition_by(&bytes);
		let partition_by = decode_partition_by(partition_by_str)?;
		Ok(Some(Series {
			id,
			namespace,
			name,
			columns: Self::list_columns(rx, id)?,
			tag,
			key,
			primary_key: Self::find_primary_key(rx, id)?,
			partition_by,
			time: decode_series_time(&bytes)?,
			encoding: decode_series_encoding(&bytes)?,
			row_shape: RowShapeId(series::get_row_shape(&bytes)),
		}))
	}

	pub(crate) fn find_series_metadata(
		rx: &mut Transaction<'_>,
		series_id: SeriesId,
		partitions: &[Partition],
	) -> Result<Vec<Option<SeriesPartitionMetadata>>, ValueError> {
		let keys: Vec<TaggedKey> = partitions
			.iter()
			.map(|partition| SeriesPartitionMetadataKey::new(series_id, partition.clone()).into())
			.collect();
		let mut found = Vec::with_capacity(keys.len());
		for multi in rx.get(&keys)? {
			found.push(match multi {
				Some(multi) => {
					Some(decode_series_partition_metadata(EncodedPodRow::view(&multi.bytes))?)
				}
				None => None,
			});
		}
		Ok(found)
	}

	pub(crate) fn find_series_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Series>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceSeriesKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_series = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let series_name = series_namespace::get_name(bytes);
			if name == series_name {
				let TaggedKey::NamespaceSeries(key) = &multi.key else {
					return internal_err!(
						"series name link holds a key of another kind: {:?}",
						multi.key
					);
				};
				found_series = Some(key.series);
				break;
			}
		}

		drop(stream);

		let Some(series_id) = found_series else {
			return Ok(None);
		};

		Ok(Some(Self::get_series(rx, series_id)?))
	}
}
