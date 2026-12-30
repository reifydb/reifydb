// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackPolicyChangeOperations,
	policy::{Policy, PolicyOperation},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalPolicyChanges,
		entry::{Change, OperationType},
		history::History,
	},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackPolicyChangeOperations for AdminTransaction {
	fn track_policy_created(&mut self, policy: Policy, operations: Vec<PolicyOperation>) -> Result<(), ValueError> {
		self.changes.policy_operations.push((policy.id, operations));
		let change = Change {
			pre: None,
			post: Some(policy),
			op: OperationType::Create,
		};
		self.changes.add_policy_change(change);
		Ok(())
	}

	fn track_policy_updated(&mut self, pre: Policy, post: Policy) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(pre),
			post: Some(post),
			op: OperationType::Update,
		};
		self.changes.add_policy_change(change);
		Ok(())
	}

	fn track_policy_deleted(&mut self, policy: Policy) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(policy),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_policy_change(change);
		Ok(())
	}
}

impl TransactionalPolicyChanges for AdminTransaction {
	fn find_policy_by_name(&self, name: &str) -> Option<&Policy> {
		self.changes.policy.find_latest(|policy| policy.name.as_deref(), Some(name))
	}

	fn is_policy_deleted_by_name(&self, name: &str) -> bool {
		self.changes.policy.is_gone(|policy| policy.name.as_deref(), Some(name))
	}
}
