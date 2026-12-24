// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{
		binding::{Binding, BindingFormat, BindingProtocol},
		change::CatalogTrackBindingChangeOperations,
		id::{connector::BindingId, object::NamespaceId, routine::ProcedureId},
	},
	key::procedure::ProcedureKey,
};
use reifydb_transaction::{
	change::TransactionalBindingChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error::ValueError, fragment::Fragment};
use tracing::instrument;

use crate::{
	CatalogStore,
	catalog::{Catalog, name::QualifiedName},
	error::{
		CatalogError,
		kind::{CatalogObjectKind, NameKind},
	},
	store::binding::create::BindingToCreate as StoreBindingToCreate,
};

pub struct BindingToCreate {
	pub namespace: NamespaceId,
	pub name: String,
	pub procedure: ProcedureId,
	pub protocol: BindingProtocol,
	pub format: BindingFormat,
}

impl From<BindingToCreate> for StoreBindingToCreate {
	fn from(to_create: BindingToCreate) -> Self {
		StoreBindingToCreate {
			namespace: to_create.namespace,
			name: to_create.name,
			procedure: to_create.procedure,
			protocol: to_create.protocol,
			format: to_create.format,
		}
	}
}

impl Catalog {
	#[instrument(name = "catalog::binding::find", level = "trace", skip(self, txn))]
	pub fn find_binding(&self, txn: &mut Transaction<'_>, id: BindingId) -> Result<Option<Binding>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(binding) = self.cache.find_binding_at(id, cmd.version()) {
					return Ok(Some(binding));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(binding) = TransactionalBindingChanges::find_binding(admin, id) {
					return Ok(Some(binding.clone()));
				}
				if TransactionalBindingChanges::is_binding_deleted(admin, id) {
					return Ok(None);
				}
				if let Some(binding) = self.cache.find_binding_at(id, admin.version()) {
					return Ok(Some(binding));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(binding) = self.cache.find_binding_at(id, qry.version()) {
					return Ok(Some(binding));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(binding) = TransactionalBindingChanges::find_binding(t.inner, id) {
					return Ok(Some(binding.clone()));
				}
				if TransactionalBindingChanges::is_binding_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(binding) = self.cache.find_binding_at(id, t.inner.version()) {
					return Ok(Some(binding));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::binding::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_binding_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Binding>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(binding) =
					self.cache.find_binding_by_name_at(namespace, name, cmd.version())
				{
					return Ok(Some(binding));
				}
				CatalogStore::find_binding_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					name,
				)
			}
			Transaction::Admin(admin) => {
				if let Some(binding) =
					TransactionalBindingChanges::find_binding_by_name(admin, namespace, name)
				{
					return Ok(Some(binding.clone()));
				}
				if TransactionalBindingChanges::is_binding_deleted_by_name(admin, namespace, name) {
					return Ok(None);
				}
				if let Some(binding) =
					self.cache.find_binding_by_name_at(namespace, name, admin.version())
				{
					return Ok(Some(binding));
				}
				CatalogStore::find_binding_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					name,
				)
			}
			Transaction::Query(qry) => {
				if let Some(binding) =
					self.cache.find_binding_by_name_at(namespace, name, qry.version())
				{
					return Ok(Some(binding));
				}
				CatalogStore::find_binding_by_name(&mut Transaction::Query(&mut *qry), namespace, name)
			}
			Transaction::Test(t) => {
				if let Some(binding) =
					TransactionalBindingChanges::find_binding_by_name(t.inner, namespace, name)
				{
					return Ok(Some(binding.clone()));
				}
				if TransactionalBindingChanges::is_binding_deleted_by_name(t.inner, namespace, name) {
					return Ok(None);
				}
				if let Some(binding) =
					self.cache.find_binding_by_name_at(namespace, name, t.inner.version())
				{
					return Ok(Some(binding));
				}
				CatalogStore::find_binding_by_name(
					&mut Transaction::Admin(&mut *t.inner),
					namespace,
					name,
				)
			}
		}
	}

	#[instrument(name = "catalog::binding::list_for_procedure", level = "trace", skip(self, txn))]
	pub fn list_bindings_for_procedure(
		&self,
		txn: &mut Transaction<'_>,
		procedure_id: ProcedureId,
	) -> Result<Vec<Binding>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				let version = cmd.version();
				self.bindings_for_procedure_at(
					&mut Transaction::Command(&mut *cmd),
					procedure_id,
					version,
				)
			}
			Transaction::Admin(admin) => {
				let version = admin.version();
				let mut bindings = self.bindings_for_procedure_at(
					&mut Transaction::Admin(&mut *admin),
					procedure_id,
					version,
				)?;

				for change in &admin.changes.binding {
					if let Some(b) = &change.post
						&& b.procedure_id == procedure_id && !bindings
						.iter()
						.any(|existing| existing.id == b.id)
					{
						bindings.push(b.clone());
					}
				}

				bindings.retain(|b| !admin.is_binding_deleted(b.id));
				Ok(bindings)
			}
			Transaction::Query(qry) => {
				let version = qry.version();
				self.bindings_for_procedure_at(
					&mut Transaction::Query(&mut *qry),
					procedure_id,
					version,
				)
			}
			Transaction::Test(t) => {
				let version = t.inner.version();
				let mut bindings = self.bindings_for_procedure_at(
					&mut Transaction::Admin(&mut *t.inner),
					procedure_id,
					version,
				)?;

				for change in &t.inner.changes.binding {
					if let Some(b) = &change.post
						&& b.procedure_id == procedure_id && !bindings
						.iter()
						.any(|existing| existing.id == b.id)
					{
						bindings.push(b.clone());
					}
				}

				bindings.retain(|b| !t.inner.is_binding_deleted(b.id));
				Ok(bindings)
			}
		}
	}

	fn bindings_for_procedure_at(
		&self,
		txn: &mut Transaction<'_>,
		procedure_id: ProcedureId,
		version: CommitVersion,
	) -> Result<Vec<Binding>, ValueError> {
		if let Some(bindings) = self.cache.list_bindings_for_procedure_at(procedure_id, version) {
			return Ok(bindings);
		}
		let mut bindings = CatalogStore::list_bindings_all(txn)?;
		bindings.retain(|binding| binding.procedure_id == procedure_id);
		Ok(bindings)
	}

	pub fn find_binding_by_protocol(
		&self,
		txn: &mut AdminTransaction,
		protocol: &BindingProtocol,
	) -> Result<Option<Binding>, ValueError> {
		let bindings = CatalogStore::list_bindings_all(&mut Transaction::Admin(&mut *txn))?;
		Ok(bindings.into_iter().find(|binding| match (&binding.protocol, protocol) {
			(
				BindingProtocol::Http {
					method,
					path,
				},
				BindingProtocol::Http {
					method: wanted_method,
					path: wanted_path,
				},
			) => method.as_str() == wanted_method.as_str() && path == wanted_path,
			(
				BindingProtocol::Grpc {
					name,
				},
				BindingProtocol::Grpc {
					name: wanted,
				},
			) => name == wanted,
			(
				BindingProtocol::Ws {
					name,
				},
				BindingProtocol::Ws {
					name: wanted,
				},
			) => name == wanted,
			_ => false,
		}))
	}

	#[instrument(name = "catalog::binding::create", level = "info", skip(self, txn, to_create))]
	pub fn create_binding(
		&self,
		txn: &mut AdminTransaction,
		to_create: BindingToCreate,
	) -> Result<Binding, ValueError> {
		self.reject_name_taken(
			&mut Transaction::Admin(&mut *txn),
			QualifiedName {
				namespace: to_create.namespace,
				name: &Fragment::internal(&to_create.name),
			},
			NameKind::Binding,
		)?;
		if let Some(existing) = self.find_binding_by_name(
			&mut Transaction::Admin(&mut *txn),
			to_create.namespace,
			&to_create.name,
		)? {
			let _ = existing;
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Binding,
				namespace: to_create.namespace.to_string(),
				name: to_create.name.clone(),
				fragment: Fragment::internal(to_create.name.clone()),
			}
			.into());
		}

		match &to_create.protocol {
			BindingProtocol::Http {
				method,
				path,
			} => {
				if self.find_binding_by_protocol(txn, &to_create.protocol)?.is_some() {
					return Err(CatalogError::AlreadyExists {
						kind: CatalogObjectKind::Binding,
						namespace: to_create.namespace.to_string(),
						name: format!("{} {}", method.as_str(), path),
						fragment: Fragment::internal(format!("{} {}", method.as_str(), path)),
					}
					.into());
				}
			}
			BindingProtocol::Grpc {
				name,
			} => {
				if self.find_binding_by_protocol(txn, &to_create.protocol)?.is_some() {
					return Err(CatalogError::AlreadyExists {
						kind: CatalogObjectKind::Binding,
						namespace: to_create.namespace.to_string(),
						name: name.clone(),
						fragment: Fragment::internal(name.clone()),
					}
					.into());
				}
			}
			BindingProtocol::Ws {
				name,
			} => {
				if self.find_binding_by_protocol(txn, &to_create.protocol)?.is_some() {
					return Err(CatalogError::AlreadyExists {
						kind: CatalogObjectKind::Binding,
						namespace: to_create.namespace.to_string(),
						name: name.clone(),
						fragment: Fragment::internal(name.clone()),
					}
					.into());
				}
			}
		}

		txn.mark_read(&ProcedureKey::new(to_create.procedure).into())?;
		let binding = CatalogStore::create_binding(txn, to_create.into())?;
		txn.track_binding_created(binding.clone())?;
		Ok(binding)
	}

	#[instrument(name = "catalog::binding::list_all", level = "trace", skip(self, txn))]
	pub fn list_bindings_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Binding>, ValueError> {
		CatalogStore::list_bindings_all(txn)
	}

	#[instrument(name = "catalog::binding::drop", level = "info", skip(self, txn))]
	pub fn drop_binding(&self, txn: &mut AdminTransaction, id: BindingId) -> Result<(), ValueError> {
		let pre = CatalogStore::find_binding(&mut Transaction::Admin(&mut *txn), id)?;
		if let Some(pre) = pre {
			CatalogStore::drop_binding(txn, id)?;
			txn.track_binding_deleted(pre)?;
		}
		Ok(())
	}
}
