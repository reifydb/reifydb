// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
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

use crate::{CatalogStore, store::sink::shape::sink};

impl CatalogStore {
	pub(crate) fn list_sinks_all(rx: &mut Transaction<'_>) -> Result<Vec<Sink>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(SinkKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			let bytes = EncodedCatalogRow::view(&entry.bytes);

			let id = SinkId(sink::get_id(bytes));
			let namespace = NamespaceId(sink::get_namespace(bytes));
			let name = sink::get_name(bytes).to_string();
			let source_namespace = NamespaceId(sink::get_source_namespace(bytes));
			let source_name = sink::get_source_name(bytes).to_string();
			let connector = sink::get_connector(bytes).to_string();
			let config_json = sink::get_config(bytes);
			let config: Vec<(String, String)> =
				from_str(config_json).map_err(|e| CatalogError::SinkConfigCorrupt {
					name: name.clone(),
					reason: e.to_string(),
				})?;

			result.push(Sink {
				id,
				name,
				namespace,
				source_namespace,
				source_name,
				connector,
				config,
			});
		}

		Ok(result)
	}
}
