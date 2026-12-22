// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackFlowChangeOperations,
	flow::{FlowEntry, FlowId},
	id::object::NamespaceId,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalFlowChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackFlowChangeOperations for AdminTransaction {
	fn track_flow_created(&mut self, entry: FlowEntry) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(entry),
			op: OperationType::Create,
		};
		self.changes.add_flow_change(change);
		Ok(())
	}

	fn track_flow_updated(&mut self, pre: FlowEntry, post: FlowEntry) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_flow_change(change);
		Ok(())
	}

	fn track_flow_deleted(&mut self, entry: FlowEntry) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(entry),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_flow_change(change);
		Ok(())
	}
}

impl TransactionalFlowChanges for AdminTransaction {
	fn find_flow(&self, id: FlowId) -> Option<&FlowEntry> {
		self.changes.flow.find_latest(|entry| entry.flow.id, id)
	}

	fn find_flow_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&FlowEntry> {
		self.changes
			.flow
			.find_latest(|entry| (entry.flow.namespace, entry.flow.name.as_str()), (namespace, name))
	}

	fn is_flow_deleted(&self, id: FlowId) -> bool {
		self.changes.flow.is_gone(|entry| entry.flow.id, id)
	}

	fn is_flow_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.flow.is_gone(|entry| (entry.flow.namespace, entry.flow.name.as_str()), (namespace, name))
	}
}
