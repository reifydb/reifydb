// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		id::{connector::SinkId, object::NamespaceId},
		sink::Sink,
	},
	key::{catalog::object::SinkKey, namespace::NamespaceSinkKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use serde_json::from_str;

use crate::{
	CatalogStore,
	store::sink::shape::{sink, sink_namespace},
};

impl CatalogStore {
	pub(crate) fn find_sink(rx: &mut Transaction<'_>, id: SinkId) -> Result<Option<Sink>, ValueError> {
		let Some(multi) = rx.get(&[SinkKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::from(multi.bytes);
		let id = SinkId(sink::get_id(&bytes));
		let namespace = NamespaceId(sink::get_namespace(&bytes));
		let name = sink::get_name(&bytes).to_string();
		let source_namespace = NamespaceId(sink::get_source_namespace(&bytes));
		let source_name = sink::get_source_name(&bytes).to_string();
		let connector = sink::get_connector(&bytes).to_string();
		let config_json = sink::get_config(&bytes);
		let config: Vec<(String, String)> =
			from_str(config_json).map_err(|e| CatalogError::SinkConfigCorrupt {
				name: name.clone(),
				reason: e.to_string(),
			})?;

		Ok(Some(Sink {
			id,
			name,
			namespace,
			source_namespace,
			source_name,
			connector,
			config,
		}))
	}

	pub(crate) fn find_sink_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Sink>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceSinkKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_sink = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let sink_name = sink_namespace::get_name(bytes);
			if name == sink_name {
				found_sink = Some(SinkId(sink_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(sink) = found_sink else {
			return Ok(None);
		};

		Ok(Some(Self::get_sink(rx, sink)?))
	}
}

#[cfg(test)]
pub mod tests;
