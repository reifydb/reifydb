// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackSinkChangeOperations, id::object::NamespaceId, sink::Sink,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalSinkChanges,
		entry::{Change, OperationType},
		history::History,
	},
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
	fn find_sink_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Sink> {
		self.changes.sink.find_latest(|sink| (sink.namespace, sink.name.as_str()), (namespace, name))
	}

	fn is_sink_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.sink.is_gone(|sink| (sink.namespace, sink.name.as_str()), (namespace, name))
	}
}
