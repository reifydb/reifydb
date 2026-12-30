// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_catalog_api::catalog::authentication::AuthenticationCatalog;
use reifydb_model::interface::catalog::authentication::Authentication;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::catalog::CatalogImpl;

impl AuthenticationCatalog for CatalogImpl {
	fn create_authentication(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		method: &str,
		properties: BTreeMap<String, String>,
	) -> Result<Authentication, ValueError> {
		CatalogImpl::create_authentication(self, txn, identity, method, properties)
	}

	fn find_authentication_by_identity_and_method(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
		method: &str,
	) -> Result<Option<Authentication>, ValueError> {
		CatalogImpl::find_authentication_by_identity_and_method(self, txn, identity, method)
	}

	fn list_authentications_by_method(
		&self,
		txn: &mut Transaction<'_>,
		method: &str,
	) -> Result<Vec<Authentication>, ValueError> {
		CatalogImpl::list_authentications_by_method(self, txn, method)
	}

	fn drop_authentication(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		method: &str,
	) -> Result<bool, ValueError> {
		CatalogImpl::drop_authentication(self, txn, identity, method)
	}
}
