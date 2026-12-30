// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::{id::object::NamespaceId, namespace::Namespace},
	internal,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn get_namespace(rx: &mut Transaction<'_>, namespace: NamespaceId) -> Result<Namespace, ValueError> {
		CatalogStore::find_namespace(rx, namespace)?.ok_or_else(|| {
			ValueError(Box::new(internal!(
				"Namespace with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				namespace
			)))
		})
	}
}

#[cfg(test)]
pub mod tests;
