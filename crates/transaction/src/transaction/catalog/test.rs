// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackTestChangeOperations,
	id::{object::NamespaceId, routine::TestId},
	test::Test,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalTestChanges,
		entry::{Change, OperationType},
		history::History,
	},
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
		self.changes.test.find_latest(|test| test.id, id)
	}

	fn find_test_by_name(&self, namespace: NamespaceId, name: &str) -> Option<&Test> {
		self.changes.test.find_latest(|test| (test.namespace, test.name.as_str()), (namespace, name))
	}

	fn is_test_deleted(&self, id: TestId) -> bool {
		self.changes.test.is_gone(|test| test.id, id)
	}

	fn is_test_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.test.is_gone(|test| (test.namespace, test.name.as_str()), (namespace, name))
	}
}
