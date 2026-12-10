// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::{
		change::CatalogTrackNamespaceChangeOperations, id::object::NamespaceId, namespace::Namespace,
	},
	internal,
};
use reifydb_transaction::{
	change::TransactionalNamespaceChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{error, error::ValueError, fragment::Fragment};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::{Catalog, name::QualifiedName},
	error::{CatalogError, CatalogObjectKind, NameKind},
	store::namespace::create::NamespaceToCreate as StoreNamespaceToCreate,
};

#[derive(Debug, Clone)]
pub struct NamespaceToCreate {
	pub namespace_fragment: Option<Fragment>,
	pub name: String,
	pub local_name: String,
	pub parent_id: NamespaceId,
	pub grpc: Option<String>,
	pub token: Option<String>,
}

impl From<NamespaceToCreate> for StoreNamespaceToCreate {
	fn from(to_create: NamespaceToCreate) -> Self {
		StoreNamespaceToCreate {
			namespace_fragment: to_create.namespace_fragment,
			name: to_create.name,
			local_name: to_create.local_name,
			parent_id: to_create.parent_id,
			grpc: to_create.grpc,
			token: to_create.token,
		}
	}
}

impl Catalog {
	#[instrument(name = "catalog::namespace::find", level = "trace", skip(self, txn))]
	pub fn find_namespace(
		&self,
		txn: &mut Transaction<'_>,
		id: NamespaceId,
	) -> Result<Option<Namespace>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(namespace) = self.cache.find_namespace_at(id, cmd.version()) {
					return Ok(Some(namespace));
				}

				if let Some(namespace) =
					CatalogStore::find_namespace(&mut Transaction::Command(&mut *cmd), id)?
				{
					warn!("Namespace with ID {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(namespace));
				}

				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(namespace) = TransactionalNamespaceChanges::find_namespace(admin, id) {
					return Ok(Some(namespace.clone()));
				}

				if TransactionalNamespaceChanges::is_namespace_deleted(admin, id) {
					return Ok(None);
				}

				if let Some(namespace) = self.cache.find_namespace_at(id, admin.version()) {
					return Ok(Some(namespace));
				}

				if let Some(namespace) =
					CatalogStore::find_namespace(&mut Transaction::Admin(&mut *admin), id)?
				{
					warn!("Namespace with ID {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(namespace));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(namespace) = self.cache.find_namespace_at(id, qry.version()) {
					return Ok(Some(namespace));
				}

				if let Some(namespace) =
					CatalogStore::find_namespace(&mut Transaction::Query(&mut *qry), id)?
				{
					warn!("Namespace with ID {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(namespace));
				}

				Ok(None)
			}
			Transaction::Test(mut t) => {
				if let Some(ns) = TransactionalNamespaceChanges::find_namespace(t.inner, id) {
					return Ok(Some(ns.clone()));
				}
				if TransactionalNamespaceChanges::is_namespace_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(ns) = CatalogStore::find_namespace(
					&mut Transaction::Test(Box::new(t.reborrow())),
					id,
				)? {
					return Ok(Some(ns));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::namespace::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_namespace_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: &str,
	) -> Result<Option<Namespace>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(namespace) = self.cache.find_namespace_by_name_at(name, cmd.version()) {
					return Ok(Some(namespace));
				}

				if let Some(namespace) = CatalogStore::find_namespace_by_name(
					&mut Transaction::Command(&mut *cmd),
					name,
				)? {
					warn!("Namespace '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(namespace));
				}

				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(namespace) =
					TransactionalNamespaceChanges::find_namespace_by_name(admin, name)
				{
					return Ok(Some(namespace.clone()));
				}

				if TransactionalNamespaceChanges::is_namespace_deleted_by_name(admin, name) {
					return Ok(None);
				}

				if let Some(namespace) = self.cache.find_namespace_by_name_at(name, admin.version()) {
					return Ok(Some(namespace));
				}

				if let Some(namespace) = CatalogStore::find_namespace_by_name(
					&mut Transaction::Admin(&mut *admin),
					name,
				)? {
					warn!("Namespace '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(namespace));
				}

				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(namespace) = self.cache.find_namespace_by_name_at(name, qry.version()) {
					return Ok(Some(namespace));
				}

				if let Some(namespace) =
					CatalogStore::find_namespace_by_name(&mut Transaction::Query(&mut *qry), name)?
				{
					warn!("Namespace '{}' found in storage but not in CatalogCache", name);
					return Ok(Some(namespace));
				}

				Ok(None)
			}
			Transaction::Test(mut t) => {
				if let Some(ns) = TransactionalNamespaceChanges::find_namespace_by_name(t.inner, name) {
					return Ok(Some(ns.clone()));
				}
				if TransactionalNamespaceChanges::is_namespace_deleted_by_name(t.inner, name) {
					return Ok(None);
				}
				if let Some(ns) = CatalogStore::find_namespace_by_name(
					&mut Transaction::Test(Box::new(t.reborrow())),
					name,
				)? {
					return Ok(Some(ns));
				}
				Ok(None)
			}
		}
	}

	fn find_child_namespace(
		&self,
		txn: &mut Transaction<'_>,
		parent_id: NamespaceId,
		name: &str,
	) -> Result<Option<Namespace>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(ns) = self.cache.find_child_namespace_at(parent_id, name, cmd.version()) {
					return Ok(Some(ns));
				}
				let all = CatalogStore::list_namespaces_all(&mut Transaction::Command(&mut *cmd))?;
				Ok(all.into_iter().find(|ns| ns.local_name() == name && ns.parent_id() == parent_id))
			}
			Transaction::Admin(admin) => {
				if let Some(ns) = admin.changes.namespace.iter().rev().find_map(|change| {
					change.post
						.as_ref()
						.filter(|ns| ns.local_name() == name && ns.parent_id() == parent_id)
				}) {
					return Ok(Some(ns.clone()));
				}
				if let Some(ns) = self.cache.find_child_namespace_at(parent_id, name, admin.version()) {
					return Ok(Some(ns));
				}
				let all = CatalogStore::list_namespaces_all(&mut Transaction::Admin(&mut *admin))?;
				Ok(all.into_iter().find(|ns| ns.local_name() == name && ns.parent_id() == parent_id))
			}
			Transaction::Query(qry) => {
				if let Some(ns) = self.cache.find_child_namespace_at(parent_id, name, qry.version()) {
					return Ok(Some(ns));
				}
				let all = CatalogStore::list_namespaces_all(&mut Transaction::Query(&mut *qry))?;
				Ok(all.into_iter().find(|ns| ns.local_name() == name && ns.parent_id() == parent_id))
			}
			Transaction::Test(t) => {
				if let Some(ns) = t.inner.changes.namespace.iter().rev().find_map(|change| {
					change.post
						.as_ref()
						.filter(|ns| ns.local_name() == name && ns.parent_id() == parent_id)
				}) {
					return Ok(Some(ns.clone()));
				}
				if let Some(ns) = self.cache.find_child_namespace_at(parent_id, name, t.inner.version())
				{
					return Ok(Some(ns));
				}
				let all = CatalogStore::list_namespaces_all(&mut Transaction::Admin(&mut *t.inner))?;
				Ok(all.into_iter().find(|ns| ns.local_name() == name && ns.parent_id() == parent_id))
			}
		}
	}

	pub fn find_namespace_by_segments(
		&self,
		txn: &mut Transaction<'_>,
		segments: &[&str],
	) -> Result<Option<Namespace>, ValueError> {
		if segments.is_empty() {
			return self.find_namespace_by_name(txn, "default");
		}

		let mut current = match self.find_namespace_by_name(txn, segments[0])? {
			Some(ns) => ns,
			None => return Ok(None),
		};

		for &segment in &segments[1..] {
			match self.find_child_namespace(txn, current.id(), segment)? {
				Some(ns) => current = ns,
				None => return Ok(None),
			}
		}

		Ok(Some(current))
	}

	pub fn find_namespace_by_path(
		&self,
		txn: &mut Transaction<'_>,
		path: &str,
	) -> Result<Option<Namespace>, ValueError> {
		let segments: Vec<&str> = path.split("::").collect();
		self.find_namespace_by_segments(txn, &segments)
	}

	#[instrument(name = "catalog::namespace::get", level = "trace", skip(self, txn))]
	pub fn get_namespace(&self, txn: &mut Transaction<'_>, id: NamespaceId) -> Result<Namespace, ValueError> {
		self.find_namespace(txn, id)?.ok_or_else(|| {
			error!(internal!(
				"Namespace with ID {} not found in catalog. This indicates a critical catalog inconsistency.",
				id
			))
		})
	}

	#[instrument(name = "catalog::namespace::get_by_name", level = "trace", skip(self, txn, name))]
	pub fn get_namespace_by_name(
		&self,
		txn: &mut Transaction<'_>,
		name: impl Into<Fragment> + Send,
	) -> Result<Namespace, ValueError> {
		let name = name.into();
		self.find_namespace_by_name(txn, name.text())?.ok_or_else(|| {
			CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: name.text().to_string(),
				name: name.text().to_string(),
				fragment: name.clone(),
			}
			.into()
		})
	}

	#[instrument(name = "catalog::namespace::create", level = "info", skip(self, txn, to_create))]
	pub fn create_namespace(
		&self,
		txn: &mut AdminTransaction,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		let name = match &to_create.namespace_fragment {
			Some(fragment) if fragment.text() == to_create.local_name => fragment.clone(),
			_ => Fragment::internal(&to_create.local_name),
		};
		self.reject_name_taken(
			&mut Transaction::Admin(&mut *txn),
			QualifiedName {
				namespace: to_create.parent_id,
				name: &name,
			},
			NameKind::Namespace,
		)?;
		let namespace = CatalogStore::create_namespace(txn, to_create.into())?;
		txn.track_namespace_created(namespace.clone())?;
		Ok(namespace)
	}

	pub fn create_namespace_with_id(
		&self,
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		to_create: NamespaceToCreate,
	) -> Result<Namespace, ValueError> {
		let namespace = CatalogStore::create_namespace_with_id(txn, namespace_id, to_create.into())?;
		txn.track_namespace_created(namespace.clone())?;
		Ok(namespace)
	}

	#[instrument(name = "catalog::namespace::drop", level = "info", skip(self, txn))]
	pub fn drop_namespace(&self, txn: &mut AdminTransaction, namespace: Namespace) -> Result<(), ValueError> {
		let id = namespace.id();
		self.drop_child_namespaces(txn, id)?;
		self.drop_durable_subscriptions_in(txn, id)?;
		self.drop_routines_in(txn, id)?;
		self.drop_connectors_in(txn, id)?;
		self.drop_views_in(txn, id)?;
		self.drop_tables_in(txn, id)?;
		self.drop_storages_in(txn, id)?;
		self.drop_types_in(txn, id)?;
		CatalogStore::drop_namespace(txn, id)?;
		txn.track_namespace_deleted(namespace)?;
		Ok(())
	}

	fn drop_child_namespaces(&self, txn: &mut AdminTransaction, parent: NamespaceId) -> Result<(), ValueError> {
		let mut children = self.list_namespaces_all(&mut Transaction::Admin(&mut *txn))?;
		children.retain(|child| child.parent_id() == parent);
		for child in children {
			self.drop_namespace(txn, child)?;
		}
		Ok(())
	}

	fn drop_durable_subscriptions_in(
		&self,
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
	) -> Result<(), ValueError> {
		for subscription in self.list_durable_subscriptions_all(&mut Transaction::Admin(&mut *txn))? {
			if subscription.namespace == namespace {
				self.drop_durable_subscription(txn, subscription)?;
			}
		}
		Ok(())
	}

	fn drop_routines_in(&self, txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let mut bindings = self.list_bindings_all(&mut Transaction::Admin(&mut *txn))?;
		bindings.retain(|binding| binding.namespace == namespace);
		for binding in bindings {
			self.drop_binding(txn, binding.id)?;
		}
		for handler in
			CatalogStore::list_handler_ids_in_namespace(&mut Transaction::Admin(&mut *txn), namespace)?
		{
			self.drop_handler(txn, handler)?;
		}
		let mut procedures = self.list_procedures_all(&mut Transaction::Admin(&mut *txn))?;
		procedures.retain(|procedure| procedure.namespace() == namespace);
		for procedure in procedures {
			self.drop_procedure(txn, procedure.id())?;
		}
		for test in CatalogStore::list_test_ids_in_namespace(&mut Transaction::Admin(&mut *txn), namespace)? {
			self.drop_test(txn, test)?;
		}
		Ok(())
	}

	fn drop_connectors_in(&self, txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let mut sources = self.list_sources_all(&mut Transaction::Admin(&mut *txn))?;
		sources.retain(|source| source.namespace == namespace);
		for source in sources {
			self.drop_source(txn, source)?;
		}
		let mut sinks = self.list_sinks_all(&mut Transaction::Admin(&mut *txn))?;
		sinks.retain(|sink| sink.namespace == namespace);
		for sink in sinks {
			self.drop_sink(txn, sink)?;
		}
		Ok(())
	}

	fn drop_views_in(&self, txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let mut flows = self.list_flows_all(&mut Transaction::Admin(&mut *txn))?;
		flows.retain(|flow| flow.namespace == namespace);
		for flow in flows {
			self.drop_flow(txn, flow)?;
		}
		let mut groups = self.list_windowed_view_groups_all(&mut Transaction::Admin(&mut *txn))?;
		groups.retain(|group| group.namespace == namespace);
		for group in groups {
			self.drop_windowed_view_group(txn, group)?;
		}
		let mut views = self.list_views_all(&mut Transaction::Admin(&mut *txn))?;
		views.retain(|view| view.namespace() == namespace);
		for view in views {
			self.drop_view(txn, view)?;
		}
		Ok(())
	}

	fn drop_tables_in(&self, txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let mut relationships = self.list_relationships_all(&mut Transaction::Admin(&mut *txn))?;
		relationships.retain(|relationship| relationship.namespace == namespace);
		for relationship in relationships {
			self.drop_relationship(txn, namespace, relationship.source_table, &relationship.name)?;
		}
		let mut tables = self.list_tables(&mut Transaction::Admin(&mut *txn))?;
		tables.retain(|table| table.namespace == namespace);
		for table in tables {
			self.drop_table(txn, table)?;
		}
		Ok(())
	}

	fn drop_storages_in(&self, txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		let mut ringbuffers = self.list_ringbuffers(&mut Transaction::Admin(&mut *txn))?;
		ringbuffers.retain(|ringbuffer| ringbuffer.namespace == namespace);
		for ringbuffer in ringbuffers {
			self.drop_ringbuffer(txn, ringbuffer)?;
		}
		for queue in self.list_queues_in_namespace(&mut Transaction::Admin(&mut *txn), namespace)? {
			self.drop_queue(txn, queue)?;
		}
		let mut series = self.list_series(&mut Transaction::Admin(&mut *txn))?;
		series.retain(|series| series.namespace == namespace);
		for series in series {
			self.drop_series(txn, series)?;
		}
		Ok(())
	}

	fn drop_types_in(&self, txn: &mut AdminTransaction, namespace: NamespaceId) -> Result<(), ValueError> {
		for dictionary in self.list_dictionaries(&mut Transaction::Admin(&mut *txn), namespace)? {
			self.drop_dictionary(txn, dictionary)?;
		}
		for sumtype in self.list_sumtypes(&mut Transaction::Admin(&mut *txn), namespace)? {
			self.drop_sumtype(txn, sumtype)?;
		}
		Ok(())
	}

	#[instrument(name = "catalog::namespace::list_all", level = "trace", skip(self, txn))]
	pub fn list_namespaces_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<Namespace>, ValueError> {
		CatalogStore::list_namespaces_all(txn)
	}

	#[instrument(name = "catalog::namespace::update_grpc", level = "debug", skip(self, txn))]
	pub fn update_namespace_grpc(
		&self,
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		grpc: Option<String>,
	) -> Result<(), ValueError> {
		CatalogStore::update_namespace_grpc(txn, namespace_id, grpc)?;

		let updated = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		txn.track_namespace_created(updated)?;
		Ok(())
	}
}
