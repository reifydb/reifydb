// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackPolicyChangeOperations,
	policy::{Policy, PolicyId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalPolicyChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackPolicyChangeOperations for AdminTransaction {
	fn track_policy_created(&mut self, policy: Policy) -> Result<(), ValueError> {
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
	fn find_policy(&self, id: PolicyId) -> Option<&Policy> {
		for change in self.changes.policy.iter().rev() {
			if let Some(policy) = &change.post {
				if policy.id == id {
					return Some(policy);
				}
			} else if let Some(policy) = &change.pre
				&& policy.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_policy_by_name(&self, name: &str) -> Option<&Policy> {
		for change in self.changes.policy.iter().rev() {
			if let Some(policy) = &change.post {
				if policy.name.as_deref() == Some(name) {
					return Some(policy);
				}
			} else if let Some(policy) = &change.pre
				&& policy.name.as_deref() == Some(name)
				&& change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_policy_deleted_by_name(&self, name: &str) -> bool {
		self.changes.policy.iter().rev().any(|change| {
			change.op == OperationType::Delete
				&& change.pre.as_ref().map(|p| p.name.as_deref() == Some(name)).unwrap_or(false)
		})
	}
}
