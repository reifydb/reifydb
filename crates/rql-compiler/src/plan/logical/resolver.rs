// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::{
	error::diagnostic::flow::flow_view_poisoned,
	interface::{
		catalog::{
			flow::FlowStatus,
			id::object::NamespaceId,
			namespace::Namespace,
			view::ViewKind,
			vtable::{VTable, VTableId},
		},
		resolved::{
			ResolvedNamespace,
			buffer::{ResolvedDictionary, ResolvedQueue, ResolvedRingBuffer, ResolvedSeries},
			object::ResolvedObject,
			table::{ResolvedTable, ResolvedTableVirtual},
			view::{ResolvedDeferredView, ResolvedTransactionalView},
		},
	},
};
use reifydb_rql_plan::error::{IdentifierError, ObjectNotFoundError};
use reifydb_rql_syntax::ast::identifier::UnresolvedObjectIdentifier;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment};

pub const NAMESPACE_DEFAULT: &str = "default";

pub enum ResolvedSource {
	Object(ResolvedObject),
	Remote {
		address: String,
		token: Option<String>,
		local_namespace: String,
		remote_name: String,
	},
}

pub fn resolve_unresolved_source(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	unresolved: &UnresolvedObjectIdentifier,
) -> Result<ResolvedSource, ValueError> {
	let (namespace_str, ns_def) = resolve_namespace_context(catalog, tx, unresolved)?;
	let name_str = unresolved.name.text();

	if let Some(remote) = remote_source(&ns_def, &namespace_str, name_str) {
		return Ok(remote);
	}

	probe_object_in_namespace(catalog, tx, unresolved, &ns_def, &namespace_str, name_str)
}

#[inline]
fn resolve_namespace_context(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	unresolved: &UnresolvedObjectIdentifier,
) -> Result<(String, Namespace), ValueError> {
	let namespace_str = if !unresolved.namespace.is_empty() {
		unresolved.namespace.iter().map(|s| s.text()).collect::<Vec<_>>().join("::")
	} else {
		NAMESPACE_DEFAULT.to_string()
	};

	let ns_def = if !unresolved.namespace.is_empty() {
		let ns_fragment = unresolved.namespace[0].to_owned().with_text(&namespace_str);
		catalog.get_namespace_by_name(tx, ns_fragment)?
	} else {
		catalog.get_namespace_by_name(tx, NAMESPACE_DEFAULT)?
	};

	Ok((namespace_str, ns_def))
}

#[inline]
fn remote_source(ns_def: &Namespace, namespace_str: &str, name_str: &str) -> Option<ResolvedSource> {
	ns_def.address().map(|address| ResolvedSource::Remote {
		address: address.to_string(),
		token: ns_def.token().map(|s| s.to_string()),
		local_namespace: namespace_str.to_string(),
		remote_name: name_str.to_string(),
	})
}

#[inline]
fn probe_object_in_namespace(
	catalog: &Catalog,
	tx: &mut Transaction<'_>,
	unresolved: &UnresolvedObjectIdentifier,
	ns_def: &Namespace,
	namespace_str: &str,
	name_str: &str,
) -> Result<ResolvedSource, ValueError> {
	let namespace_fragment = Fragment::internal(ns_def.name());
	let namespace = ResolvedNamespace::new(namespace_fragment, ns_def.clone());
	let name_fragment = Fragment::internal(name_str);
	let _alias_fragment = unresolved.alias.as_ref().map(|a| Fragment::internal(a.text()));

	if let Some(virtual_def) = catalog.find_vtable_user_by_name(tx, ns_def.id(), name_str) {
		return Ok(ResolvedSource::Object(ResolvedObject::TableVirtual(ResolvedTableVirtual::new(
			name_fragment,
			namespace,
			(*virtual_def).clone(),
		))));
	}

	if matches!(
		ns_def.id(),
		NamespaceId::SYSTEM
			| NamespaceId::SYSTEM_FLOW
			| NamespaceId::SYSTEM_FLOW_OPERATOR
			| NamespaceId::SYSTEM_FLOW_OPERATOR_LIBRARY
			| NamespaceId::SYSTEM_PROCEDURE
			| NamespaceId::SYSTEM_BINDING
			| NamespaceId::SYSTEM_QUEUE
			| NamespaceId::SYSTEM_AUTHENTICATION
			| NamespaceId::SYSTEM_ENUM
			| NamespaceId::SYSTEM_EVENT
			| NamespaceId::SYSTEM_VIRTUAL_TABLE
			| NamespaceId::SYSTEM_ROW_SHAPE
			| NamespaceId::SYSTEM_POLICY
			| NamespaceId::SYSTEM_SUBSCRIPTION
			| NamespaceId::SYSTEM_PRIMARY_KEY
			| NamespaceId::SYSTEM_COLUMN
			| NamespaceId::SYSTEM_IDENTITY
			| NamespaceId::SYSTEM_WINDOWED_VIEW_GROUP
	) {
		let def = VTable {
			id: VTableId(0),
			namespace: ns_def.id(),
			name: name_str.to_string(),
			columns: vec![],
		};

		return Ok(ResolvedSource::Object(ResolvedObject::TableVirtual(ResolvedTableVirtual::new(
			name_fragment,
			namespace,
			def,
		))));
	}

	if let Some(table) = catalog.find_table_by_name(tx, ns_def.id(), name_str)? {
		return Ok(ResolvedSource::Object(ResolvedObject::Table(ResolvedTable::new(
			name_fragment,
			namespace,
			table,
		))));
	}

	if let Some(ringbuffer) = catalog.find_ringbuffer_by_name(tx, ns_def.id(), name_str)? {
		return Ok(ResolvedSource::Object(ResolvedObject::RingBuffer(ResolvedRingBuffer::new(
			name_fragment,
			namespace,
			ringbuffer,
		))));
	}

	if let Some(view) = catalog.find_view_by_name(tx, ns_def.id(), name_str)? {
		let object = match view.kind() {
			ViewKind::Deferred => {
				if let Some(flow) = catalog.find_flow_by_name(tx, ns_def.id(), name_str)?
					&& let FlowStatus::Poisoned {
						reason,
					} = &flow.status
				{
					return Err(ValueError(Box::new(flow_view_poisoned(
						ns_def.name(),
						name_str,
						reason,
					))));
				}
				ResolvedObject::DeferredView(ResolvedDeferredView::new(name_fragment, namespace, view))
			}
			ViewKind::Transactional => ResolvedObject::TransactionalView(ResolvedTransactionalView::new(
				name_fragment,
				namespace,
				view,
			)),
		};
		return Ok(ResolvedSource::Object(object));
	}

	if let Some(dictionary) = catalog.find_dictionary_by_name(tx, ns_def.id(), name_str)? {
		return Ok(ResolvedSource::Object(ResolvedObject::Dictionary(ResolvedDictionary::new(
			name_fragment,
			namespace,
			dictionary,
		))));
	}

	if let Some(series) = catalog.find_series_by_name(tx, ns_def.id(), name_str)? {
		return Ok(ResolvedSource::Object(ResolvedObject::Series(ResolvedSeries::new(
			name_fragment,
			namespace,
			series,
		))));
	}

	if let Some(queue) = catalog.find_queue_by_name(tx, ns_def.id(), name_str)? {
		return Ok(ResolvedSource::Object(ResolvedObject::Queue(ResolvedQueue::new(
			name_fragment,
			namespace,
			queue,
		))));
	}

	Err(IdentifierError::SourceNotFound(ObjectNotFoundError {
		namespace: namespace_str.to_string(),
		name: name_str.to_string(),
		fragment: unresolved.name.to_owned(),
	})
	.into())
}
