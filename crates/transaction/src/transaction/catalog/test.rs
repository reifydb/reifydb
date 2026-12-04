// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackTestChangeOperations,
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalTestChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackTestChangeOperations for AdminTransaction {
	fn track_test_created(&mut self, test: Test) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(test),
			op: OperationType::Create,
		};
		self.changes.add_test_change(change);
		Ok(())
	}

	fn track_test_deleted(&mut self, test: Test) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(test),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_test_change(change);
		Ok(())
	}
}

impl TransactionalTestChanges for AdminTransaction {
	fn find_test(&self, id: TestId) -> Option<&Test> {
		for change in self.changes.test.iter().rev() {
			if let Some(test) = &change.post {
				if test.id == id {
					return Some(test);
				}
			} else if let Some(test) = &change.pre
				&& test.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_test_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Test> {
		for change in self.changes.test.iter().rev() {
			if let Some(test) = &change.post {
				if test.namespace == namespace && test.name == name {
					return Some(test);
				}
			} else if let Some(test) = &change.pre
				&& test.namespace == namespace
				&& test.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_test_deleted(&self, id: TestId) -> bool {
		self.changes.test.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|t| t.id) == Some(id)
		})
	}

	fn is_test_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.test.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|t| t.namespace == namespace && t.name == name)
					.unwrap_or(false)
		})
	}
}
