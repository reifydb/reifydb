// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackSourceChangeOperations,
	id::{connector::SourceId, object::NamespaceId},
	source::Source,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalSourceChanges},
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
	fn find_source(&self, id: SourceId) -> Option<&Source> {
		for change in self.changes.source.iter().rev() {
			if let Some(source) = &change.post
				&& source.id == id
			{
				return Some(source);
			}
			if let Some(source) = &change.pre
				&& source.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_source_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Source> {
		for change in self.changes.source.iter().rev() {
			if let Some(source) = &change.post
				&& source.namespace == namespace
				&& source.name == name
			{
				return Some(source);
			}
			if let Some(source) = &change.pre
				&& source.namespace == namespace
				&& source.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_source_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.source.iter().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|s| s.namespace == namespace && s.name == name)
					.unwrap_or(false)
		})
	}
}
