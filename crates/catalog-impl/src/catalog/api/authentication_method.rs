// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::authentication_method::AuthenticationMethodCatalog;
use reifydb_model::interface::catalog::authentication_method::{
	AuthenticationMethod, AuthenticationMethodId, AuthenticationMethodToCreate,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::catalog::CatalogImpl;

impl AuthenticationMethodCatalog for CatalogImpl {
	fn find_authentication_method_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<AuthenticationMethod>, ValueError> {
		CatalogImpl::find_authentication_method_by_name(self, txn, name)
	}

	fn get_authentication_method_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<AuthenticationMethod, ValueError> {
		CatalogImpl::get_authentication_method_by_name(self, txn, name)
	}

	fn create_authentication_method(
		&self,
		txn: &mut AdminTransaction,
		to_create: AuthenticationMethodToCreate,
	) -> Result<AuthenticationMethod, ValueError> {
		CatalogImpl::create_authentication_method(self, txn, to_create)
	}

	fn alter_authentication_method(
		&self,
		txn: &mut AdminTransaction,
		method: AuthenticationMethod,
	) -> Result<(), ValueError> {
		CatalogImpl::alter_authentication_method(self, txn, method)
	}

	fn drop_authentication_method(
		&self,
		txn: &mut AdminTransaction,
		id: AuthenticationMethodId,
	) -> Result<(), ValueError> {
		CatalogImpl::drop_authentication_method(self, txn, id)
	}
}
