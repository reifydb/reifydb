// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackNamespaceChangeOperations, id::object::NamespaceId, namespace::Namespace,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalNamespaceChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackNamespaceChangeOperations for AdminTransaction {
	fn track_namespace_created(&mut self, namespace: Namespace) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(namespace),
			op: OperationType::Create,
		};
		self.changes.add_namespace_change(change);
		Ok(())
	}

	fn track_namespace_deleted(&mut self, namespace: Namespace) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(namespace),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_namespace_change(change);
		Ok(())
	}
}

impl TransactionalNamespaceChanges for AdminTransaction {
	fn find_namespace(&self, id: NamespaceId) -> Option<&Namespace> {
		for change in self.changes.namespace.iter().rev() {
			if let Some(namespace) = &change.post {
				if namespace.id() == id {
					return Some(namespace);
				}
			} else if let Some(namespace) = &change.pre
				&& namespace.id() == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_namespace_by_name(&self, name: &str) -> Option<&Namespace> {
		for change in self.changes.namespace.iter().rev() {
			if let Some(namespace) = &change.post {
				if namespace.name() == name {
					return Some(namespace);
				}
			} else if let Some(namespace) = &change.pre
				&& namespace.name() == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_namespace_deleted(&self, id: NamespaceId) -> bool {
		self.changes.namespace.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|s| s.id()) == Some(id)
		})
	}

	fn is_namespace_deleted_by_name(&self, name: &str) -> bool {
		self.changes.namespace.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|s| s.name()) == Some(name)
		})
	}
}
