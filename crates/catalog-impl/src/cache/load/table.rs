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
		table::Table,
	},
	internal_err,
	key::{any::TaggedKey, catalog::object::TableKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::{
	CatalogStore,
	store::table::{decode_table_time, shape::table},
};

pub(crate) fn load_tables(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = TableKey::full_scan();
	let mut stream = rx.range(range, RangeScope::All, 1024)?;

	let mut tables = Vec::new();
	for entry in stream.by_ref() {
		let multi = entry?;
		let version = multi.version;

		let pk_id = get_table_primary_key_id(&multi);
		let primary_key = pk_id.and_then(|id| catalog.find_primary_key_at(id, version));
		let table = convert_table(multi, primary_key)?;
		if let Some(id) = pk_id {
			catalog.set_primary_key_object(ObjectId::Table(table.id), id);
		}
		tables.push((table, version));
	}
	drop(stream);

	for (mut table, version) in tables {
		table.columns = CatalogStore::load_columns(rx, table.id)?;
		catalog.set_table(table.id, version, Some(table));
	}

	Ok(())
}

fn convert_table(multi: MultiVersionRow<TaggedKey>, primary_key: Option<PrimaryKey>) -> Result<Table, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let TaggedKey::Table(key) = &multi.key else {
		return internal_err!("table row holds a key of another kind: {:?}", multi.key);
	};
	let id = key.table;
	let namespace = NamespaceId(table::get_namespace(&bytes));
	let name = table::get_name(&bytes).to_string();

	let partition_by_str = table::get_partition_by(&bytes);
	let partition_by = decode_partition_by(partition_by_str)?;
	let time = decode_table_time(&bytes)?;
	Ok(Table {
		id,
		name,
		namespace,
		columns: vec![],
		row_shape: RowShapeId(table::get_row_shape(&bytes)),
		primary_key,
		partition_by,
		time,
	})
}

fn get_table_primary_key_id<K>(multi: &MultiVersionRow<K>) -> Option<PrimaryKeyId> {
	let pk_id_raw = table::get_primary_key(EncodedCatalogRow::view(&multi.bytes));
	if pk_id_raw == 0 {
		None
	} else {
		Some(PrimaryKeyId(pk_id_raw))
	}
}
