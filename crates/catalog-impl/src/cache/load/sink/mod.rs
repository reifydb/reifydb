// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::{
		id::{connector::SinkId, object::NamespaceId},
		sink::Sink,
	},
	key::catalog::object::SinkKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use serde_json::from_str;

use super::CatalogCache;
use crate::store::sink::shape::sink;

pub(crate) fn load_sinks(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = SinkKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let version = multi.version;
		let sink = convert_sink(multi)?;
		catalog.set_sink(sink.id, version, Some(sink));
	}

	Ok(())
}

fn convert_sink<K>(multi: MultiVersionRow<K>) -> Result<Sink, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let id = SinkId(sink::get_id(&bytes));
	let namespace = NamespaceId(sink::get_namespace(&bytes));
	let name = sink::get_name(&bytes).to_string();
	let source_namespace = NamespaceId(sink::get_source_namespace(&bytes));
	let source_name = sink::get_source_name(&bytes).to_string();
	let connector = sink::get_connector(&bytes).to_string();
	let config_json = sink::get_config(&bytes);
	let config: Vec<(String, String)> = from_str(config_json).map_err(|e| CatalogError::SinkConfigCorrupt {
		name: name.clone(),
		reason: e.to_string(),
	})?;

	Ok(Sink {
		id,
		namespace,
		name,
		source_namespace,
		source_name,
		connector,
		config,
	})
}

#[cfg(test)]
mod tests;
