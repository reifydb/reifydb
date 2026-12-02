// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_core::interface::catalog::{
	change::{CatalogTrackGrantedRoleChangeOperations, CatalogTrackRoleChangeOperations},
	identity::{GrantedRole, Role, RoleId},
};
use reifydb_transaction::{
	change::{TransactionalGrantedRoleChanges, TransactionalRoleChanges},
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment, value::identity::IdentityId};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::Catalog,
	error::{CatalogError, CatalogObjectKind},
};

impl Catalog {
	#[instrument(name = "catalog::role::find_by_name", level = "trace", skip(self, txn))]
	pub fn find_role_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Option<Role>, ValueError> {
		match txn.reborrow() {
			Transaction::Admin(admin) => {
				if let Some(role) = TransactionalRoleChanges::find_role_by_name(admin, name) {
					return Ok(Some(role.clone()));
				}

				if TransactionalRoleChanges::is_role_deleted_by_name(admin, name) {
					return Ok(None);
				}

				if let Some(role) = self.cache.find_role_by_name_at(name, admin.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role_by_name(&mut Transaction::Admin(&mut *admin), name)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(role));
				}

				Ok(None)
			}
			Transaction::Command(cmd) => {
				if let Some(role) = self.cache.find_role_by_name_at(name, cmd.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role_by_name(&mut Transaction::Command(&mut *cmd), name)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(role));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(role) = self.cache.find_role_by_name_at(name, qry.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role_by_name(&mut Transaction::Query(&mut *qry), name)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(role));
				}

				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(role) = TransactionalRoleChanges::find_role_by_name(t.inner, name) {
					return Ok(Some(role.clone()));
				}

				if TransactionalRoleChanges::is_role_deleted_by_name(t.inner, name) {
					return Ok(None);
				}

				if let Some(role) = self.cache.find_role_by_name_at(name, t.inner.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role_by_name(&mut Transaction::Admin(&mut *t.inner), name)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(role));
				}

				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::role::find", level = "trace", skip(self, txn))]
	pub fn find_role(&self, txn: &mut Transaction<'_>, role_id: RoleId) -> Result<Option<Role>, ValueError> {
		match txn.reborrow() {
			Transaction::Admin(admin) => {
				if let Some(role) = TransactionalRoleChanges::find_role(admin, role_id) {
					return Ok(Some(role.clone()));
				}

				if TransactionalRoleChanges::is_role_deleted(admin, role_id) {
					return Ok(None);
				}

				if let Some(role) = self.cache.find_role_at(role_id, admin.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role(&mut Transaction::Admin(&mut *admin), role_id)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", role_id);
					return Ok(Some(role));
				}

				Ok(None)
			}
			Transaction::Command(cmd) => {
				if let Some(role) = self.cache.find_role_at(role_id, cmd.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role(&mut Transaction::Command(&mut *cmd), role_id)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", role_id);
					return Ok(Some(role));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(role) = self.cache.find_role_at(role_id, qry.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role(&mut Transaction::Query(&mut *qry), role_id)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", role_id);
					return Ok(Some(role));
				}

				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(role) = TransactionalRoleChanges::find_role(t.inner, role_id) {
					return Ok(Some(role.clone()));
				}

				if TransactionalRoleChanges::is_role_deleted(t.inner, role_id) {
					return Ok(None);
				}

				if let Some(role) = self.cache.find_role_at(role_id, t.inner.version()) {
					return Ok(Some(role));
				}

				if let Some(role) =
					CatalogStore::find_role(&mut Transaction::Admin(&mut *t.inner), role_id)?
				{
					warn!("Role '{}' found in storage but not in CatalogCache", role_id);
					return Ok(Some(role));
				}

				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::role::create", level = "info", skip(self, txn))]
	pub fn create_role(&self, txn: &mut AdminTransaction, name: &str) -> Result<Role, ValueError> {
		let role = CatalogStore::create_role(txn, name)?;
		txn.track_role_created(role.clone())?;
		Ok(role)
	}

	#[instrument(name = "catalog::role::drop", level = "info", skip(self, txn))]
	pub fn drop_role(&self, txn: &mut AdminTransaction, role_id: RoleId) -> Result<(), ValueError> {
		if let Some(role) = CatalogStore::find_role(&mut Transaction::Admin(&mut *txn), role_id)? {
			CatalogStore::drop_role(txn, role_id)?;
			txn.track_role_deleted(role)?;
		} else {
			CatalogStore::drop_role(txn, role_id)?;
		}
		Ok(())
	}

	#[instrument(name = "catalog::identity::grant_role", level = "debug", skip(self, txn))]
	pub fn grant_role(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role_id: RoleId,
	) -> Result<GrantedRole, ValueError> {
		let ir = CatalogStore::grant_role(txn, identity, role_id)?;
		txn.track_granted_role_created(ir.clone())?;
		Ok(ir)
	}

	#[instrument(name = "catalog::identity::revoke_role", level = "debug", skip(self, txn))]
	pub fn revoke_role(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		role_id: RoleId,
	) -> Result<(), ValueError> {
		let ir = GrantedRole {
			identity,
			role_id,
		};
		CatalogStore::revoke_role(txn, identity, role_id)?;
		txn.track_granted_role_deleted(ir)?;
		Ok(())
	}

	#[instrument(name = "catalog::identity::find_role_names_for_identity", level = "trace", skip(self, txn))]
	pub fn find_role_names_for_identity(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Vec<String>, ValueError> {
		match txn.reborrow() {
			Transaction::Admin(admin) => {
				let version = admin.version();
				let mut names = Vec::new();
				let mut seen_roles = HashSet::new();

				for ir in TransactionalGrantedRoleChanges::find_granted_roles_for_identity(
					admin, identity,
				) {
					if !TransactionalRoleChanges::is_role_deleted(admin, ir.role_id) {
						if let Some(role) =
							TransactionalRoleChanges::find_role(admin, ir.role_id)
						{
							seen_roles.insert(ir.role_id);
							names.push(role.name.clone());
						} else if let Some(role) = self.cache.find_role_at(ir.role_id, version)
						{
							seen_roles.insert(ir.role_id);
							names.push(role.name);
						}
					}
				}

				for ir in self.cache.find_granted_roles_at(identity, version) {
					if !seen_roles.contains(&ir.role_id)
						&& !TransactionalGrantedRoleChanges::is_granted_role_deleted(
							admin, identity, ir.role_id,
						) && let Some(role) = self.cache.find_role_at(ir.role_id, version)
					{
						names.push(role.name);
					}
				}

				Ok(names)
			}
			Transaction::Test(t) => {
				let version = t.inner.version();
				let mut names = Vec::new();
				let mut seen_roles = HashSet::new();

				for ir in TransactionalGrantedRoleChanges::find_granted_roles_for_identity(
					t.inner, identity,
				) {
					if !TransactionalRoleChanges::is_role_deleted(t.inner, ir.role_id) {
						if let Some(role) =
							TransactionalRoleChanges::find_role(t.inner, ir.role_id)
						{
							seen_roles.insert(ir.role_id);
							names.push(role.name.clone());
						} else if let Some(role) = self.cache.find_role_at(ir.role_id, version)
						{
							seen_roles.insert(ir.role_id);
							names.push(role.name);
						}
					}
				}

				for ir in self.cache.find_granted_roles_at(identity, version) {
					if !seen_roles.contains(&ir.role_id)
						&& !TransactionalGrantedRoleChanges::is_granted_role_deleted(
							t.inner, identity, ir.role_id,
						) && let Some(role) = self.cache.find_role_at(ir.role_id, version)
					{
						names.push(role.name);
					}
				}

				Ok(names)
			}
			_ => {
				let version = match txn.reborrow() {
					Transaction::Command(cmd) => cmd.version(),
					Transaction::Query(qry) => qry.version(),
					_ => unreachable!(),
				};

				let granted_roles = self.cache.find_granted_roles_at(identity, version);
				let mut names = Vec::with_capacity(granted_roles.len());
				for ir in granted_roles {
					if let Some(role) = self.cache.find_role_at(ir.role_id, version) {
						names.push(role.name);
					}
				}
				Ok(names)
			}
		}
	}

	pub fn get_role_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Role, ValueError> {
		self.find_role_by_name(txn, name)?.ok_or_else(|| {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Role,
				namespace: "system".to_string(),
				name: name.to_string(),
				fragment: Fragment::None,
			}
			.into()
		})
	}
}
