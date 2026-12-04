// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackSinkChangeOperations,
	id::{connector::SinkId, object::NamespaceId},
	sink::Sink,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalSinkChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackSinkChangeOperations for AdminTransaction {
	fn track_sink_created(&mut self, sink: Sink) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(sink),
			op: OperationType::Create,
		};
		self.changes.add_sink_change(change);
		Ok(())
	}

	fn track_sink_deleted(&mut self, sink: Sink) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(sink),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_sink_change(change);
		Ok(())
	}
}

impl TransactionalSinkChanges for AdminTransaction {
	fn find_sink(&self, id: SinkId) -> Option<&Sink> {
		for change in self.changes.sink.iter().rev() {
			if let Some(sink) = &change.post
				&& sink.id == id
			{
				return Some(sink);
			}
			if let Some(sink) = &change.pre
				&& sink.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_sink_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Sink> {
		for change in self.changes.sink.iter().rev() {
			if let Some(sink) = &change.post
				&& sink.namespace == namespace
				&& sink.name == name
			{
				return Some(sink);
			}
			if let Some(sink) = &change.pre
				&& sink.namespace == namespace
				&& sink.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_sink_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.sink.iter().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|s| s.namespace == namespace && s.name == name)
					.unwrap_or(false)
		})
	}
}
