// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::interface::store::MultiVersionRow;
use reifydb_model::{
	interface::catalog::{
		id::{connector::SourceId, object::NamespaceId},
		source::Source,
	},
	key::{any::TaggedKey, catalog::object::SourceKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use serde_json::from_str;

use super::CatalogCache;
use crate::store::source::shape::source;

pub(crate) fn load_sources(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = SourceKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;

		if !matches!(&multi.key, TaggedKey::Source(_)) {
			continue;
		}
		let version = multi.version;
		let source = convert_source(multi)?;
		catalog.set_source(source.id, version, Some(source));
	}

	Ok(())
}

fn convert_source<K>(multi: MultiVersionRow<K>) -> Result<Source, ValueError> {
	let bytes = EncodedCatalogRow::from(multi.bytes);
	let id = SourceId(source::get_id(&bytes));
	let namespace = NamespaceId(source::get_namespace(&bytes));
	let name = source::get_name(&bytes).to_string();
	let connector = source::get_connector(&bytes).to_string();
	let config_json = source::get_config(&bytes);
	let config: Vec<(String, String)> = from_str(config_json).map_err(|e| CatalogError::SourceConfigCorrupt {
		name: name.clone(),
		reason: e.to_string(),
	})?;
	let target_namespace = NamespaceId(source::get_target_namespace(&bytes));
	let target_name = source::get_target_name(&bytes).to_string();

	Ok(Source {
		id,
		namespace,
		name,
		connector,
		config,
		target_namespace,
		target_name,
	})
}

#[cfg(test)]
mod tests;
