// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_model::{
	interface::catalog::binding::Binding,
	key::{any::TaggedKey, catalog::handler::BindingKey},
};
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::find::decode_binding;
use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn list_bindings_all(rx: &mut Transaction<'_>) -> Result<Vec<Binding>, ValueError> {
		let mut out = Vec::new();
		let stream = rx.range(BindingKey::full_scan(), RangeScope::All, 1024)?;
		for entry in stream {
			let entry = entry?;
			if matches!(&entry.key, TaggedKey::Binding(_)) {
				out.push(decode_binding(EncodedCatalogRow::view(&entry.bytes)));
			}
		}
		Ok(out)
	}
}
