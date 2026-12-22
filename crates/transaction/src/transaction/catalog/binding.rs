// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	binding::Binding,
	change::CatalogTrackBindingChangeOperations,
	id::{connector::BindingId, object::NamespaceId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalBindingChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackBindingChangeOperations for AdminTransaction {
	fn track_binding_created(&mut self, binding: Binding) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(binding),
			op: OperationType::Create,
		};
		self.changes.add_binding_change(change);
		Ok(())
	}

	fn track_binding_deleted(&mut self, binding: Binding) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(binding),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_binding_change(change);
		Ok(())
	}
}

impl TransactionalBindingChanges for AdminTransaction {
	fn find_binding(&self, id: BindingId) -> Option<&Binding> {
		self.changes.binding.find_latest(|binding| binding.id, id)
	}

	fn find_binding_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Binding> {
		self.changes
			.binding
			.find_latest(|binding| (binding.namespace, binding.name.as_str()), (namespace, name))
	}

	fn is_binding_deleted(&self, id: BindingId) -> bool {
		self.changes.binding.is_gone(|binding| binding.id, id)
	}

	fn is_binding_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.binding.is_gone(|binding| (binding.namespace, binding.name.as_str()), (namespace, name))
	}
}
