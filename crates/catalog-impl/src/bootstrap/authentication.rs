// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::object::NamespaceId;
use reifydb_transaction_api::transaction::admin::AdminTransaction;
use reifydb_value::error::ValueError;

use super::ensure_namespace;
use crate::{cache::CatalogCache, catalog::CatalogImpl};

pub fn bootstrap_system_authentication(catalog: &CatalogCache, admin: &mut AdminTransaction) -> Result<(), ValueError> {
	let catalog_api = CatalogImpl::new(catalog.clone());

	ensure_namespace(
		&catalog_api,
		&mut *admin,
		NamespaceId::SYSTEM_AUTHENTICATION,
		"system::authentication",
		"authentication",
		NamespaceId::SYSTEM,
	)?;

	Ok(())
}
