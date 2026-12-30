// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackNamespaceChangeOperations, id::object::NamespaceId, namespace::Namespace,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalNamespaceChanges,
		entry::{Change, OperationType},
		history::History,
	},
	interceptor::namespace::{
		NamespacePostCreateContext, NamespacePostUpdateContext, NamespacePreDeleteContext,
		NamespacePreUpdateContext,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackNamespaceChangeOperations for AdminTransaction {
	fn track_namespace_created(&mut self, namespace: Namespace) -> Result<(), ValueError> {
		self.interceptors.namespace_post_create.execute(NamespacePostCreateContext::new(&namespace))?;
		let change = Change {
			pre: None,
			post: Some(namespace),
			op: OperationType::Create,
		};
		self.changes.add_namespace_change(change);
		Ok(())
	}

	fn track_namespace_updated(&mut self, pre: Namespace, post: Namespace) -> Result<(), ValueError> {
		self.interceptors.namespace_pre_update.execute(NamespacePreUpdateContext::new(&pre))?;
		self.interceptors.namespace_post_update.execute(NamespacePostUpdateContext::new(&pre, &post))?;
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_namespace_change(change);
		Ok(())
	}

	fn track_namespace_deleted(&mut self, namespace: Namespace) -> Result<(), ValueError> {
		self.interceptors.namespace_pre_delete.execute(NamespacePreDeleteContext::new(&namespace))?;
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
		self.changes.namespace.find_latest(Namespace::id, id)
	}

	fn find_namespace_by_name(&self, name: &str) -> Option<&Namespace> {
		self.changes.namespace.find_latest(|namespace| namespace.name(), name)
	}

	fn is_namespace_deleted(&self, id: NamespaceId) -> bool {
		self.changes.namespace.is_gone(Namespace::id, id)
	}

	fn is_namespace_deleted_by_name(&self, name: &str) -> bool {
		self.changes.namespace.is_gone(Namespace::name, name)
	}
}
