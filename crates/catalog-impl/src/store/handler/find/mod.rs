// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::{
		handler::Handler,
		id::{object::NamespaceId, routine::HandlerId},
	},
	key::{catalog::handler::HandlerKey, namespace::NamespaceHandlerKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::handler::{handler_from_row, shape::handler_namespace},
};

impl CatalogStore {
	pub(crate) fn find_handler(
		rx: &mut Transaction<'_>,
		handler_id: HandlerId,
	) -> Result<Option<Handler>, ValueError> {
		let Some(multi) = rx.get(&[HandlerKey::new(handler_id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		Ok(Some(handler_from_row(EncodedCatalogRow::view(&multi.bytes))))
	}

	pub(crate) fn find_handler_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<Handler>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceHandlerKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_id = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let entry_name = handler_namespace::get_name(bytes);
			if name == entry_name {
				found_id = Some(HandlerId(handler_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(id) = found_id else {
			return Ok(None);
		};

		Ok(Some(Self::get_handler(rx, id)?))
	}

	pub(crate) fn find_first_handler_name_in_namespace(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Option<String>, ValueError> {
		let mut stream = rx.range(NamespaceHandlerKey::full_scan(namespace), RangeScope::All, 1024)?;
		let Some(entry) = stream.next() else {
			return Ok(None);
		};
		let multi = entry?;
		Ok(Some(handler_namespace::get_name(EncodedCatalogRow::view(&multi.bytes)).to_string()))
	}
}

#[cfg(test)]
pub mod tests;
