// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	change::CatalogTrackDurableSubscriptionChangeOperations,
	durable_subscription::DurableSubscription,
	id::object::{DurableSubscriptionId, NamespaceId},
};
use reifydb_value::error::ValueError;

use crate::{
	change::{Change, OperationType, TransactionalDurableSubscriptionChanges},
	transaction::admin::AdminTransaction,
};

impl CatalogTrackDurableSubscriptionChangeOperations for AdminTransaction {
	fn track_durable_subscription_created(&mut self, subscription: DurableSubscription) -> Result<(), ValueError> {
		let change = Change {
			pre: None,
			post: Some(subscription),
			op: OperationType::Create,
		};
		self.changes.add_durable_subscription_change(change);
		Ok(())
	}

	fn track_durable_subscription_deleted(&mut self, subscription: DurableSubscription) -> Result<(), ValueError> {
		let change = Change {
			pre: Some(subscription),
			post: None,
			op: OperationType::Delete,
		};
		self.changes.add_durable_subscription_change(change);
		Ok(())
	}
}

impl TransactionalDurableSubscriptionChanges for AdminTransaction {
	fn find_durable_subscription(&self, id: DurableSubscriptionId) -> Option<&DurableSubscription> {
		for change in self.changes.durable_subscription.iter().rev() {
			if let Some(subscription) = &change.post
				&& subscription.id == id
			{
				return Some(subscription);
			}
			if let Some(subscription) = &change.pre
				&& subscription.id == id && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn find_durable_subscription_by_name(
		&self,
		namespace: NamespaceId,
		name: &str,
	) -> Option<&DurableSubscription> {
		for change in self.changes.durable_subscription.iter().rev() {
			if let Some(subscription) = &change.post
				&& subscription.namespace == namespace
				&& subscription.name == name
			{
				return Some(subscription);
			}
			if let Some(subscription) = &change.pre
				&& subscription.namespace == namespace
				&& subscription.name == name && change.op == OperationType::Delete
			{
				return None;
			}
		}
		None
	}

	fn is_durable_subscription_deleted(&self, id: DurableSubscriptionId) -> bool {
		self.changes.durable_subscription.iter().rev().any(|change| {
			change.op == OperationType::Delete && change.pre.as_ref().map(|s| s.id) == Some(id)
		})
	}

	fn is_durable_subscription_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes.durable_subscription.iter().any(|change| {
			change.op == OperationType::Delete
				&& change
					.pre
					.as_ref()
					.map(|s| s.namespace == namespace && s.name == name)
					.unwrap_or(false)
		})
	}
}
