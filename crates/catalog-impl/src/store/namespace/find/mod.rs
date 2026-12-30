// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, catalog::EncodedCatalogRow};
use reifydb_model::{
	interface::catalog::{id::object::NamespaceId, namespace::Namespace},
	key::namespace::NamespaceKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::namespace::{convert_namespace, shape::namespace},
};

impl CatalogStore {
	pub(crate) fn find_namespace_by_name(
		rx: &mut Transaction<'_>,
		name: impl AsRef<str>,
	) -> Result<Option<Namespace>, ValueError> {
		let name = name.as_ref();

		let stream = rx.range(NamespaceKey::full_scan(), RangeScope::All, 1024)?;

		for entry in stream {
			let multi = entry?;
			let bytes: &EncodedBytes = &multi.bytes;
			let namespace_name = namespace::get_name(EncodedCatalogRow::view(bytes));
			if name == namespace_name {
				return Ok(Some(convert_namespace(multi)?));
			}
		}

		Ok(None)
	}

	pub(crate) fn find_namespace(
		rx: &mut Transaction<'_>,
		id: NamespaceId,
	) -> Result<Option<Namespace>, ValueError> {
		rx.get(&[NamespaceKey::new(id).into()])?.pop().flatten().map(convert_namespace).transpose()
	}
}

#[cfg(test)]
pub mod tests;
