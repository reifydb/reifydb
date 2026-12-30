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
	pub(crate) fn find_sumtype(
		rx: &mut Transaction<'_>,
		sumtype_id: SumTypeId,
	) -> Result<Option<SumType>, ValueError> {
		let Some(multi) = rx.get(&[SumTypeKey::new(sumtype_id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		Ok(Some(sumtype_from_bytes(EncodedCatalogRow::view(&multi.bytes))?))
	}

	pub(crate) fn find_sumtype_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<SumType>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceSumTypeKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_id = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let entry_name = sumtype_namespace::get_name(bytes);
			if name == entry_name {
				found_id = Some(SumTypeId(sumtype_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(id) = found_id else {
			return Ok(None);
		};

		Ok(Some(Self::get_sumtype(rx, id)?))
	}
}

#[cfg(test)]
pub mod tests;
