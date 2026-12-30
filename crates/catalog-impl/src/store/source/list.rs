// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		id::{connector::SourceId, object::NamespaceId},
		source::Source,
	},
	key::catalog::object::SourceKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use serde_json::from_str;

use crate::{CatalogStore, store::source::shape::source};

impl CatalogStore {
	pub(crate) fn list_sources_all(rx: &mut Transaction<'_>) -> Result<Vec<Source>, ValueError> {
		let mut result = Vec::new();

		let stream = rx.range(SourceKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let entry = entry?;
			let bytes = EncodedCatalogRow::view(&entry.bytes);

			let id = SourceId(source::get_id(bytes));
			let namespace = NamespaceId(source::get_namespace(bytes));
			let name = source::get_name(bytes).to_string();
			let connector = source::get_connector(bytes).to_string();
			let config_json = source::get_config(bytes);
			let config: Vec<(String, String)> =
				from_str(config_json).map_err(|e| CatalogError::SourceConfigCorrupt {
					name: name.clone(),
					reason: e.to_string(),
				})?;
			let target_namespace = NamespaceId(source::get_target_namespace(bytes));
			let target_name = source::get_target_name(bytes).to_string();

			result.push(Source {
				id,
				name,
				namespace,
				connector,
				config,
				target_namespace,
				target_name,
			});
		}

		Ok(result)
	}
}
