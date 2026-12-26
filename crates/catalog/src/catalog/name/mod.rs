// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::{
	buffer::QueueId,
	object::{NamespaceId, ViewId},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::{
	CatalogStore,
	catalog::Catalog,
	error::{CatalogError, kind::NameKind},
};

mod hook;

#[derive(Debug, Clone, Copy)]
pub struct QualifiedName<'a> {
	pub namespace: NamespaceId,
	pub name: &'a Fragment,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NameAllowed {
	pub queue: Option<QueueId>,
	pub view: Option<ViewId>,
	pub namespace: Option<NamespaceId>,
	pub subscription_queue_namespace: bool,
}

impl Catalog {
	pub fn reject_name_taken(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
	) -> Result<(), ValueError> {
		self.reject_name_taken_allowing(txn, target, creating, NameAllowed::default())
	}

	pub fn reject_name_taken_allowing(
		&self,
		txn: &mut Transaction<'_>,
		target: QualifiedName<'_>,
		creating: NameKind,
		allowed: NameAllowed,
	) -> Result<(), ValueError> {
		let QualifiedName {
			namespace,
			name,
		} = target;
		if namespace == NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE {
			if !allowed.subscription_queue_namespace {
				self.reject_subscription_queue_namespace(namespace, name)?;
			}
		} else if !txn.identity().is_system() {
			self.reject_system_namespace(txn, namespace, name)?;
		}
		let text = name.text();
		let Some(existing) = self.find_name_holder(txn, namespace, text, creating, allowed)? else {
			return self.reject_hook_mismatch(txn, target, creating, allowed);
		};
		let parent = self.get_namespace(txn, namespace)?;
		Err(CatalogError::NameTaken {
			existing,
			namespace: parent.name().to_string(),
			name: text.to_string(),
			fragment: name.clone(),
		}
		.into())
	}

	pub fn reject_subscription_queue_namespace(
		&self,
		namespace: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		if namespace == NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE {
			return Err(CatalogError::SystemNamespaceReserved {
				namespace: "system::subscription::queue".to_string(),
				fragment: name.clone(),
			}
			.into());
		}
		Ok(())
	}

	pub fn reject_system_namespace(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let Some(target) = self.find_namespace(txn, namespace)? else {
			return Ok(());
		};
		let full = target.name();
		if full == "system" || full.starts_with("system::") {
			return Err(CatalogError::SystemNamespaceReserved {
				namespace: full.to_string(),
				fragment: name.clone(),
			}
			.into());
		}
		Ok(())
	}

	fn find_name_holder(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		text: &str,
		creating: NameKind,
		allowed: NameAllowed,
	) -> Result<Option<NameKind>, ValueError> {
		if creating != NameKind::Table && self.find_table_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Table));
		}
		if creating != NameKind::RingBuffer && self.find_ringbuffer_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::RingBuffer));
		}
		if creating != NameKind::View
			&& let Some(view) = self.find_view_by_name(txn, namespace, text)?
			&& allowed.view != Some(view.id())
		{
			return Ok(Some(NameKind::View));
		}
		if creating != NameKind::Dictionary && self.find_dictionary_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Dictionary));
		}
		if creating != NameKind::Series && self.find_series_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Series));
		}
		if creating != NameKind::Queue
			&& let Some(queue) = self.find_queue_by_name(txn, namespace, text)?
			&& allowed.queue != Some(queue.id)
		{
			return Ok(Some(NameKind::Queue));
		}
		if creating != NameKind::EnumOrEvent && self.find_sumtype_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::EnumOrEvent));
		}
		if creating != NameKind::Procedure
			&& creating != NameKind::Handler
			&& self.find_procedure_by_name(txn, namespace, text)?.is_some()
		{
			return Ok(Some(NameKind::Procedure));
		}
		if creating != NameKind::Handler
			&& creating != NameKind::Procedure
			&& self.find_handler_by_name(txn, namespace, text)?.is_some()
		{
			return Ok(Some(NameKind::Handler));
		}
		if creating != NameKind::Flow && self.find_flow_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Flow));
		}
		if creating != NameKind::WindowedViewGroup
			&& self.find_windowed_view_group_by_name(txn, namespace, text)?.is_some()
		{
			return Ok(Some(NameKind::WindowedViewGroup));
		}
		if creating != NameKind::DurableSubscription
			&& self.find_durable_subscription_by_name(txn, namespace, text)?.is_some()
		{
			return Ok(Some(NameKind::DurableSubscription));
		}
		if creating != NameKind::Sink && self.find_sink_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Sink));
		}
		if creating != NameKind::Source && self.find_source_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Source));
		}
		if self.find_test_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Test));
		}
		if creating != NameKind::Binding && self.find_binding_by_name(txn, namespace, text)?.is_some() {
			return Ok(Some(NameKind::Binding));
		}
		if creating != NameKind::Namespace {
			let parent = self.get_namespace(txn, namespace)?;
			if let Some(child) =
				self.find_namespace_by_name(txn, &format!("{}::{}", parent.name(), text))?
				&& allowed.namespace != Some(child.id())
			{
				return Ok(Some(NameKind::Namespace));
			}
		}
		if creating != NameKind::VirtualTable && self.find_vtable_user_by_name(txn, namespace, text).is_some() {
			return Ok(Some(NameKind::VirtualTable));
		}
		Ok(None)
	}

	pub fn find_namespace_leftover(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
	) -> Result<Option<(NameKind, String)>, ValueError> {
		if let Some(child) = self.list_namespaces_all(txn)?.into_iter().find(|ns| ns.parent_id() == namespace) {
			return Ok(Some((NameKind::Namespace, child.local_name().to_string())));
		}
		if let Some(series) = self.list_series(txn)?.into_iter().find(|s| s.namespace == namespace) {
			return Ok(Some((NameKind::Series, series.name)));
		}
		if let Some(procedure) =
			CatalogStore::list_procedures_all(txn)?.into_iter().find(|p| p.namespace() == namespace)
		{
			return Ok(Some((NameKind::Procedure, procedure.name().to_string())));
		}
		if let Some(handler) = CatalogStore::find_first_handler_name_in_namespace(txn, namespace)? {
			return Ok(Some((NameKind::Handler, handler)));
		}
		if let Some(sink) = self.list_sinks_all(txn)?.into_iter().find(|s| s.namespace == namespace) {
			return Ok(Some((NameKind::Sink, sink.name)));
		}
		if let Some(source) = self.list_sources_all(txn)?.into_iter().find(|s| s.namespace == namespace) {
			return Ok(Some((NameKind::Source, source.name)));
		}
		if let Some(test) = self.list_tests_in_namespace(txn, namespace)?.into_iter().next() {
			return Ok(Some((NameKind::Test, test.name)));
		}
		if let Some(binding) =
			CatalogStore::list_bindings_all(txn)?.into_iter().find(|b| b.namespace == namespace)
		{
			return Ok(Some((NameKind::Binding, binding.name)));
		}
		if let Some(vtable) = self.list_user_vtables().into_iter().find(|v| v.namespace == namespace) {
			return Ok(Some((NameKind::VirtualTable, vtable.name.clone())));
		}
		Ok(None)
	}
}

#[cfg(test)]
mod tests;
