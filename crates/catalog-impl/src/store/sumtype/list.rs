// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{id::object::NamespaceId, sumtype::SumType},
	key::{catalog::object::SumTypeKey, namespace::NamespaceSumTypeKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::{error::ValueError, value::sumtype::SumTypeId};

use super::sumtype_from_bytes;
use crate::{CatalogStore, store::sumtype::shape::sumtype_namespace};

impl CatalogStore {
	pub(crate) fn list_sumtypes(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<SumType>, ValueError> {
		let mut ids = Vec::new();
		{
			let stream = rx.range(NamespaceSumTypeKey::full_scan(namespace), RangeScope::All, 1024)?;
			for entry in stream {
				let multi = entry?;
				let bytes = EncodedCatalogRow::view(&multi.bytes);
				ids.push(SumTypeId(sumtype_namespace::get_id(bytes)));
			}
		}

		let mut results = Vec::new();
		for id in ids {
			if let Some(def) = Self::find_sumtype(rx, id)? {
				results.push(def);
			}
		}

		Ok(results)
	}

	pub(crate) fn list_all_sumtypes(rx: &mut Transaction<'_>) -> Result<Vec<SumType>, ValueError> {
		let mut results = Vec::new();

		let stream = rx.range(SumTypeKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream {
			let multi = entry?;
			results.push(sumtype_from_bytes(EncodedCatalogRow::view(&multi.bytes))?);
		}

		Ok(results)
	}
}
