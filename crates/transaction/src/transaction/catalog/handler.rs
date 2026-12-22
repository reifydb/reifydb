// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackHandlerChangeOperations,
	handler::Handler,
	id::{object::NamespaceId, routine::HandlerId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalHandlerChanges,
		entry::{Change, OperationType},
		history::History,
	},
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
		self.changes.handler.find_latest(|handler| handler.id, id)
	}

	fn find_handler_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Handler> {
		self.changes
			.handler
			.find_latest(|handler| (handler.namespace, handler.name.as_str()), (namespace, name))
	}

	fn is_handler_deleted(&self, id: HandlerId) -> bool {
		self.changes.handler.is_gone(|handler| handler.id, id)
	}

	fn is_handler_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.handler.is_gone(|handler| (handler.namespace, handler.name.as_str()), (namespace, name))
	}
}
