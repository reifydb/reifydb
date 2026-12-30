// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::CatalogError;
use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		id::{connector::SourceId, object::NamespaceId},
		source::Source,
	},
	key::{catalog::object::SourceKey, namespace::NamespaceSourceKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;
use serde_json::from_str;

use crate::{
	CatalogStore,
	store::source::shape::{source, source_namespace},
};

impl CatalogStore {
	pub(crate) fn find_source(rx: &mut Transaction<'_>, id: SourceId) -> Result<Option<Source>, ValueError> {
		let Some(multi) = rx.get(&[SourceKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::from(multi.bytes);
		let id = SourceId(source::get_id(&bytes));
		let namespace = NamespaceId(source::get_namespace(&bytes));
		let name = source::get_name(&bytes).to_string();
		let connector = source::get_connector(&bytes).to_string();
		let config_json = source::get_config(&bytes);
		let config: Vec<(String, String)> =
			from_str(config_json).map_err(|e| CatalogError::SourceConfigCorrupt {
				name: name.clone(),
				reason: e.to_string(),
			})?;
		let target_namespace = NamespaceId(source::get_target_namespace(&bytes));
		let target_name = source::get_target_name(&bytes).to_string();

		Ok(Some(Source {
			id,
			name,
			namespace,
			connector,
			config,
			target_namespace,
			target_name,
		}))
	}

	pub(crate) fn find_source_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Source>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceSourceKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_source = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let source_name = source_namespace::get_name(bytes);
			if name == source_name {
				found_source = Some(SourceId(source_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(source) = found_source else {
			return Ok(None);
		};

		Ok(Some(Self::get_source(rx, source)?))
	}
}

#[cfg(test)]
pub mod tests;
