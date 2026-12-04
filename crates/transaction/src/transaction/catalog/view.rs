// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackViewChangeOperations,
	id::object::{NamespaceId, ViewId},
	view::View,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalViewChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackViewChangeOperations for AdminTransaction {
	fn track_view_created(&mut self, view: View) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(view),
			op: OperationType::Create,
		};
		self.changes.add_view_change(change);
		Ok(())
	}

	fn track_view_deleted(&mut self, view: View) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(view),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_view_change(change);
		Ok(())
	}
}

impl TransactionalViewChanges for AdminTransaction {
	fn find_view(&self, id: ViewId) -> Option<&View> {
		for change in self.changes.view.iter().rev() {
			if let Some(view) = &change.post {
				if view.id() == id {
					return Some(view);
				}
			} else if let Some(view) = &change.pre
				&& view.id() == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_view_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&View> {
		for change in self.changes.view.iter().rev() {
			if let Some(view) = &change.post {
				if view.namespace() == namespace && view.name() == name {
					return Some(view);
				}
			} else if let Some(view) = &change.pre
				&& view.namespace() == namespace
				&& view.name() == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_view_deleted(&self, id: ViewId) -> bool {
		self.changes.view.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|v| v.id()) == Some(id)
		})
	}

	fn is_view_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.view.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|v| v.namespace() == namespace && v.name() == name)
					.unwrap_or(false)
		})
	}
}
