// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::id::{object::NamespaceId, routine::HandlerId},
	key::namespace::NamespaceHandlerKey,
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::handler::shape::handler_namespace};

impl CatalogStore {
	pub(crate) fn list_handler_ids_in_namespace(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Vec<HandlerId>, ValueError> {
		let stream = rx.range(NamespaceHandlerKey::full_scan(namespace), RangeScope::All, 1024)?;
		stream.map(|entry| Ok(HandlerId(handler_namespace::get_id(EncodedCatalogRow::view(&entry?.bytes)))))
			.collect()
	}
}
