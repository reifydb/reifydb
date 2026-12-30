// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::authentication_method::{
	AuthenticationMethod, AuthenticationMethodId, AuthenticationMethodToCreate,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

pub trait AuthenticationMethodCatalog {
	fn find_authentication_method_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<AuthenticationMethod>, ValueError>;

	fn get_authentication_method_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<AuthenticationMethod, ValueError>;

	fn create_authentication_method(
		&self,
		txn: &mut AdminTransaction,
		to_create: AuthenticationMethodToCreate,
	) -> Result<AuthenticationMethod, ValueError>;

	fn alter_authentication_method(
		&self,
		txn: &mut AdminTransaction,
		method: AuthenticationMethod,
	) -> Result<(), ValueError>;

	fn drop_authentication_method(
		&self,
		txn: &mut AdminTransaction,
		id: AuthenticationMethodId,
	) -> Result<(), ValueError>;
}
