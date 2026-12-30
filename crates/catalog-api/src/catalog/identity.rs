// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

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

pub trait IdentityCatalog {
	fn find_identity_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Identity>, ValueError>;

	fn find_identity_by_attribute_value(
		&self,
		txn: &mut Transaction<'_>,
		attribute_name: &str,
		value: &Value,
	) -> Result<Option<Identity>, ValueError>;

	fn find_identity(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Option<Identity>, ValueError>;

	fn create_identity(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		kind: IdentityKind,
		clock: &Clock,
		rng: &Rng,
	) -> Result<Identity, ValueError>;

	fn create_identity_with_id(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		id: IdentityId,
		kind: IdentityKind,
	) -> Result<Identity, ValueError>;

	fn rename_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		new_name: &str,
	) -> Result<Identity, ValueError>;

	fn promote_guest_to_user(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<Identity, ValueError>;

	fn enable_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<Identity, ValueError>;

	fn disable_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<Identity, ValueError>;

	fn drop_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError>;

	fn get_identity_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Identity, ValueError>;

	fn find_role_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Role>, ValueError>;

	fn create_role(&self, txn: &mut AdminTransaction, name: &str) -> Result<Role, ValueError>;

	fn drop_role(&self, txn: &mut AdminTransaction, role_id: RoleId) -> Result<(), ValueError>;

	fn grant_role(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role_id: RoleId,
	) -> Result<bool, ValueError>;

	fn revoke_role(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role_id: RoleId,
	) -> Result<bool, ValueError>;

	fn find_role_names_for_identity(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Vec<String>, ValueError>;

	fn get_role_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Role, ValueError>;
}
