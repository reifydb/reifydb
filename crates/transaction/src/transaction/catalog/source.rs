// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackSourceChangeOperations, id::object::NamespaceId, source::Source,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalSourceChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackSourceChangeOperations for AdminTransaction {
	fn track_source_created(&mut self, source: Source) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(source),
			op: OperationType::Create,
		};
		self.changes.add_source_change(change);
		Ok(())
	}

	fn track_source_deleted(&mut self, source: Source) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(source),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_source_change(change);
		Ok(())
	}
}

impl TransactionalSourceChanges for AdminTransaction {
	fn find_source_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Source> {
		self.changes.source.find_latest(|source| (source.namespace, source.name.as_str()), (namespace, name))
	}

	fn is_source_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.source.is_gone(|source| (source.namespace, source.name.as_str()), (namespace, name))
	}
}
