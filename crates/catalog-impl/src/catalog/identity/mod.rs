// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod role;

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::catalog::{
	change::{
		CatalogTrackGrantedRoleChangeOperations, CatalogTrackIdentityAttributeValueChangeOperations,
		CatalogTrackIdentityChangeOperations,
	},
	identity::Identity,
};
use reifydb_runtime::context::{clock::Clock, rng::Rng};
use reifydb_transaction_api::{
	change::TransactionalIdentityChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		identity::{IdentityId, IdentityKind},
	},
};
use tracing::{instrument, warn};

use crate::{CatalogStore, catalog::CatalogImpl};

impl CatalogImpl {
	#[instrument(name = "catalog::identity::find_by_name", level = "trace", skip(self, txn))]
	pub fn find_identity_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Identity>, ValueError> {
		match txn.reborrow() {
			Transaction::Admin(admin) => {
				if let Some(ident) = TransactionalIdentityChanges::find_identity_by_name(admin, name) {
					return Ok(Some(ident.clone()));
				}

				if TransactionalIdentityChanges::is_identity_name_vacated(admin, name) {
					return Ok(None);
				}

				if let Some(ident) = self.cache.find_identity_by_name_at(name, admin.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity_by_name(&mut Transaction::Admin(&mut *admin), name)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(ident));
				}

				Ok(None)
			}
			Transaction::Command(cmd) => {
				if let Some(ident) = self.cache.find_identity_by_name_at(name, cmd.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity_by_name(&mut Transaction::Command(&mut *cmd), name)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(ident));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(ident) = self.cache.find_identity_by_name_at(name, qry.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity_by_name(&mut Transaction::Query(&mut *qry), name)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(ident));
				}

				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(ident) = TransactionalIdentityChanges::find_identity_by_name(t.inner, name)
				{
					return Ok(Some(ident.clone()));
				}

				if TransactionalIdentityChanges::is_identity_name_vacated(t.inner, name) {
					return Ok(None);
				}

				if let Some(ident) = self.cache.find_identity_by_name_at(name, t.inner.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) = CatalogStore::find_identity_by_name(
					&mut Transaction::Admin(&mut *t.inner),
					name,
				)? {
					warn!("Identity '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(ident));
				}

				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::identity::find_by_attribute_value", level = "trace", skip(self, txn, value))]
	pub fn find_identity_by_attribute_value(
		&self,
		txn: &mut Transaction<'_>,
		attribute_name: &str,
		value: &Value,
	) -> Result<Option<Identity>, ValueError> {
		let Some(attribute) = self.find_identity_attribute_by_name(txn, attribute_name)? else {
			return Ok(None);
		};
		for attribute_value in self.find_identity_attribute_values_for_attribute(txn, attribute.id)? {
			if attribute_value.value == *value {
				return self.find_identity(txn, attribute_value.identity);
			}
		}
		Ok(None)
	}

	#[instrument(name = "catalog::identity::find", level = "trace", skip(self, txn))]
	pub fn find_identity(
		&self,
		txn: &mut Transaction<'_>,
		identity: IdentityId,
	) -> Result<Option<Identity>, ValueError> {
		match txn.reborrow() {
			Transaction::Admin(admin) => {
				if let Some(ident) = TransactionalIdentityChanges::find_identity(admin, identity) {
					return Ok(Some(ident.clone()));
				}

				if TransactionalIdentityChanges::is_identity_deleted(admin, identity) {
					return Ok(None);
				}

				if let Some(ident) = self.cache.find_identity_at(identity, admin.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity(&mut Transaction::Admin(&mut *admin), identity)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", identity);
					return Ok(Some(ident));
				}

				Ok(None)
			}
			Transaction::Command(cmd) => {
				if let Some(ident) = self.cache.find_identity_at(identity, cmd.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity(&mut Transaction::Command(&mut *cmd), identity)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", identity);
					return Ok(Some(ident));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(ident) = self.cache.find_identity_at(identity, qry.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity(&mut Transaction::Query(&mut *qry), identity)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", identity);
					return Ok(Some(ident));
				}

				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(ident) = TransactionalIdentityChanges::find_identity(t.inner, identity) {
					return Ok(Some(ident.clone()));
				}

				if TransactionalIdentityChanges::is_identity_deleted(t.inner, identity) {
					return Ok(None);
				}

				if let Some(ident) = self.cache.find_identity_at(identity, t.inner.version()) {
					return Ok(Some(ident));
				}

				if let Some(ident) =
					CatalogStore::find_identity(&mut Transaction::Admin(&mut *t.inner), identity)?
				{
					warn!("Identity '{}' found in storage but not in CatalogCache", identity);
					return Ok(Some(ident));
				}

				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::identity::create", level = "info", skip(self, txn, clock, rng))]
	pub fn create_identity(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		kind: IdentityKind,
		clock: &Clock,
		rng: &Rng,
	) -> Result<Identity, ValueError> {
		let ident = CatalogStore::create_identity(txn, name, kind, clock, rng)?;
		txn.track_identity_created(ident.clone())?;
		Ok(ident)
	}

	#[instrument(name = "catalog::identity::create_with_id", level = "info", skip(self, txn))]
	pub fn create_identity_with_id(
		&self,
		txn: &mut AdminTransaction,
		name: &str,
		id: IdentityId,
		kind: IdentityKind,
	) -> Result<Identity, ValueError> {
		let ident = CatalogStore::create_identity_with_id(txn, name, id, kind)?;
		txn.track_identity_created(ident.clone())?;
		Ok(ident)
	}

	#[instrument(name = "catalog::identity::rename", level = "info", skip(self, txn))]
	pub fn rename_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		new_name: &str,
	) -> Result<Identity, ValueError> {
		let pre = self.get_mutable_identity(txn, identity, "renamed")?;
		if pre.name == new_name {
			return Ok(pre);
		}

		if let Some(existing) = self.find_identity_by_name(&mut Transaction::Admin(&mut *txn), new_name)?
			&& existing.id != identity
		{
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Identity,
				namespace: "system".to_string(),
				name: new_name.to_string(),
				fragment: Fragment::None,
			}
			.into());
		}

		let post = Identity {
			name: new_name.to_string(),
			..pre.clone()
		};
		CatalogStore::update_identity(txn, &post)?;
		txn.track_identity_updated(pre, post.clone())?;
		Ok(post)
	}

	#[instrument(name = "catalog::identity::promote_guest", level = "info", skip(self, txn))]
	pub fn promote_guest_to_user(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<Identity, ValueError> {
		let pre = self.get_mutable_identity(txn, identity, "promoted")?;

		let kind = pre.resolved_kind();
		if kind != IdentityKind::Guest {
			return Err(CatalogError::IdentityKindInvalid {
				name: pre.name.clone(),
				reason: format!("`{kind}` is not a guest and cannot be promoted"),
				fragment: Fragment::None,
			}
			.into());
		}

		let post = Identity {
			kind: IdentityKind::User,
			..pre.clone()
		};
		CatalogStore::update_identity(txn, &post)?;
		txn.track_identity_updated(pre, post.clone())?;
		Ok(post)
	}

	#[instrument(name = "catalog::identity::enable", level = "info", skip(self, txn))]
	pub fn enable_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<Identity, ValueError> {
		let pre = self.get_mutable_identity(txn, identity, "enabled")?;

		let post = Identity {
			enabled: true,
			..pre.clone()
		};
		CatalogStore::update_identity(txn, &post)?;
		txn.track_identity_updated(pre, post.clone())?;
		Ok(post)
	}

	#[instrument(name = "catalog::identity::disable", level = "info", skip(self, txn))]
	pub fn disable_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
	) -> Result<Identity, ValueError> {
		let pre = self.get_mutable_identity(txn, identity, "disabled")?;

		let post = Identity {
			enabled: false,
			..pre.clone()
		};
		CatalogStore::update_identity(txn, &post)?;
		txn.track_identity_updated(pre, post.clone())?;
		Ok(post)
	}

	fn get_mutable_identity(
		&self,
		txn: &mut AdminTransaction,
		identity: IdentityId,
		operation: &str,
	) -> Result<Identity, ValueError> {
		if let Some(kind) = identity.sentinel_kind() {
			return Err(CatalogError::IdentityKindInvalid {
				name: identity.to_string(),
				reason: format!("`{kind}` is a built-in identity and cannot be {operation}"),
				fragment: Fragment::None,
			}
			.into());
		}

		let Some(found) = self.find_identity(&mut Transaction::Admin(&mut *txn), identity)? else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Identity,
				namespace: "system".to_string(),
				name: identity.to_string(),
				fragment: Fragment::None,
			}
			.into());
		};

		let kind = found.resolved_kind();
		if kind.is_builtin() {
			return Err(CatalogError::IdentityKindInvalid {
				name: found.name.clone(),
				reason: format!("`{kind}` is a built-in identity and cannot be {operation}"),
				fragment: Fragment::None,
			}
			.into());
		}
		Ok(found)
	}

	#[instrument(name = "catalog::identity::drop", level = "info", skip(self, txn))]
	pub fn drop_identity(&self, txn: &mut AdminTransaction, identity: IdentityId) -> Result<(), ValueError> {
		let values = CatalogStore::find_identity_attribute_values_for_identity(
			&mut Transaction::Admin(&mut *txn),
			identity,
		)?;
		let dropped = CatalogStore::find_identity(&mut Transaction::Admin(&mut *txn), identity)?;
		let credentials =
			CatalogStore::list_authentications_by_identity(&mut Transaction::Admin(&mut *txn), identity)?;
		for credential in credentials {
			self.drop_authentication(txn, identity, &credential.method)?;
		}
		for grant in CatalogStore::drop_identity(txn, identity)? {
			txn.track_granted_role_deleted(grant)?;
		}
		for value in values {
			txn.track_identity_attribute_value_deleted(value)?;
		}
		if let Some(dropped) = dropped {
			txn.track_identity_deleted(dropped)?;
		}
		Ok(())
	}

	pub fn get_identity_by_name(&self, txn: &mut Transaction<'_>, name: &str) -> Result<Identity, ValueError> {
		self.find_identity_by_name(txn, name)?.ok_or_else(|| {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Identity,
				namespace: "system".to_string(),
				name: name.to_string(),
				fragment: Fragment::None,
			}
			.into()
		})
	}
}
