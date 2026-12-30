// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::identity::IdentityCatalog;
use reifydb_model::interface::catalog::identity::{Identity, Role, RoleId};
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		identity::{IdentityId, IdentityKind},
	},
};

use crate::catalog::CatalogImpl;

impl IdentityCatalog for CatalogImpl {
	fn find_identity_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Identity>, ValueError> {
		CatalogImpl::find_identity_by_name(self, txn, name)
	}

	fn find_identity_by_attribute_value(
		&self,
		txn: &mut Transaction<'_>,
		attribute_name: &str,
		value: &Value,
	) -> Result<Option<Identity>, ValueError> {
		CatalogImpl::find_identity_by_attribute_value(self, txn, attribute_name, value)
	}

	fn find_identity(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Option<Identity>, ValueError> {
		CatalogImpl::find_identity(self, txn, identity)
	}

	fn create_identity(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		kind: IdentityKind,
		clock: &Clock,
		rng: &Rng,
	) -> Result<Identity, ValueError> {
		CatalogImpl::create_identity(self, txn, name, kind, clock, rng)
	}

	fn create_identity_with_id(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		id: IdentityId,
		kind: IdentityKind,
	) -> Result<Identity, ValueError> {
		CatalogImpl::create_identity_with_id(self, txn, name, id, kind)
	}

	fn rename_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		new_name: &str,
	) -> Result<Identity, ValueError> {
		CatalogImpl::rename_identity(self, txn, identity, new_name)
	}

	fn promote_guest_to_user(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<Identity, ValueError> {
		CatalogImpl::promote_guest_to_user(self, txn, identity)
	}

	fn enable_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<Identity, ValueError> {
		CatalogImpl::enable_identity(self, txn, identity)
	}

	fn disable_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<Identity, ValueError> {
		CatalogImpl::disable_identity(self, txn, identity)
	}

	fn drop_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError> {
		CatalogImpl::drop_identity(self, txn, identity)
	}

	fn get_identity_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Identity, ValueError> {
		CatalogImpl::get_identity_by_name(self, txn, name)
	}

	fn find_role_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Role>, ValueError> {
		CatalogImpl::find_role_by_name(self, txn, name)
	}

	fn create_role(&self, txn: &mut AdminTransaction, name: &str) -> Result<Role, ValueError> {
		CatalogImpl::create_role(self, txn, name)
	}

	fn drop_role(&self, txn: &mut AdminTransaction, role_id: RoleId) -> Result<(), ValueError> {
		CatalogImpl::drop_role(self, txn, role_id)
	}

	fn grant_role(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role_id: RoleId,
	) -> Result<bool, ValueError> {
		CatalogImpl::grant_role(self, txn, identity, role_id)
	}

	fn revoke_role(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role_id: RoleId,
	) -> Result<bool, ValueError> {
		CatalogImpl::revoke_role(self, txn, identity, role_id)
	}

	fn find_role_names_for_identity(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Vec<String>, ValueError> {
		CatalogImpl::find_role_names_for_identity(self, txn, identity)
	}

	fn get_role_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Role, ValueError> {
		CatalogImpl::get_role_by_name(self, txn, name)
	}
}
