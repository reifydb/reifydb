// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackHandlerChangeOperations,
	handler::Handler,
	id::{object::NamespaceId, routine::HandlerId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalHandlerChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackHandlerChangeOperations for AdminTransaction {
	fn track_handler_created(&mut self, handler: Handler) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(handler),
			op: OperationType::Create,
		};
		self.changes.add_handler_change(change);
		Ok(())
	}

	fn track_handler_deleted(&mut self, handler: Handler) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(handler),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_handler_change(change);
		Ok(())
	}
}

impl TransactionalHandlerChanges for AdminTransaction {
	fn find_handler_by_id(&self, id: HandlerId) -> Option<&Handler> {
		for change in self.changes.handler.iter().rev() {
			if let Some(handler) = &change.post {
				if handler.id == id {
					return Some(handler);
				}
			} else if let Some(handler) = &change.pre
				&& handler.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_handler_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Handler> {
		for change in self.changes.handler.iter().rev() {
			if let Some(handler) = &change.post {
				if handler.namespace == namespace && handler.name == name {
					return Some(handler);
				}
			} else if let Some(handler) = &change.pre
				&& handler.namespace == namespace
				&& handler.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_handler_deleted(&self, id: HandlerId) -> bool {
		self.changes.handler.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|h| h.id == id).unwrap_or(false)
		})
	}

	fn is_handler_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.handler.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|h| h.namespace == namespace && h.name == name)
					.unwrap_or(false)
		})
	}
}
