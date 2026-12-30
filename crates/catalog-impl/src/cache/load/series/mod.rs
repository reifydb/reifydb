// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{catalog::EncodedCatalogRow, shape::id::RowShapeId};
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::{
		id::{index::PrimaryKeyId, object::NamespaceId},
		key::PrimaryKey,
		object::ObjectId,
		partition::decode_partition_by,
		series::{Series, SeriesKey},
	},
	internal_err,
	key::{any::TaggedKey, series::SeriesKey as SeriesStorageKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use super::CatalogCache;
use crate::{
	CatalogStore,
	store::series::{decode_series_encoding, decode_series_time, shape::series},
};

pub(crate) fn load_series(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = SeriesStorageKey::full_scan();
	let mut stream = rx.range(range, RangeScope::All, 1024)?;

	let mut series_list = Vec::new();
	for entry in stream.by_ref() {
		let multi = entry?;
		let version = multi.version;

		let pk_id = get_series_primary_key_id(&multi);
		let primary_key = pk_id.and_then(|id| catalog.find_primary_key_at(id, version));
		let series = convert_series(multi, primary_key)?;

		if let Some(id) = pk_id {
			catalog.set_primary_key_object(ObjectId::Series(series.id), id);
		}
		series_list.push((series, version));
	}
	drop(stream);

	for (mut series, version) in series_list {
		series.columns = CatalogStore::load_columns(rx, series.id)?;
		catalog.set_series(series.id, version, Some(series));
	}

	Ok(())
}

fn convert_series(multi: MultiVersionRow<TaggedKey>, primary_key: Option<PrimaryKey>) -> Result<Series, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let TaggedKey::Series(key) = &multi.key else {
		return internal_err!("series row holds a key of another kind: {:?}", multi.key);
	};
	let id = key.series;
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

	Ok(Series {
		id,
		namespace,
		name,
		columns: vec![],
		tag,
		key,
		primary_key,
		partition_by,
		time: decode_series_time(&bytes)?,
		encoding: decode_series_encoding(&bytes)?,
		row_shape: RowShapeId(series::get_row_shape(&bytes)),
	})
}

fn get_series_primary_key_id<K>(multi: &MultiVersionRow<K>) -> Option<PrimaryKeyId> {
	let pk_id_raw = series::get_primary_key(EncodedCatalogRow::view(&multi.bytes));
	if pk_id_raw == 0 {
		None
	} else {
		Some(PrimaryKeyId(pk_id_raw))
	}
}

#[cfg(test)]
mod tests;
