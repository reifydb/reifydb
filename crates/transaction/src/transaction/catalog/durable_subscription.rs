// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	change::CatalogTrackDurableSubscriptionChangeOperations, durable_subscription::DurableSubscription,
	id::object::NamespaceId,
};
use reifydb_value::error::ValueError;

use crate::{
	change::{
		TransactionalDurableSubscriptionChanges,
		entry::{Change, OperationType},
		history::History,
	},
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
	fn find_durable_subscription_by_name(
		&self,
		namespace: NamespaceId,
		name: &str,
	) -> Option<&DurableSubscription> {
		self.changes.durable_subscription.find_latest(
			|subscription| (subscription.namespace, subscription.name.as_str()),
			(namespace, name),
		)
	}

	fn is_durable_subscription_deleted_by_name(&self, namespace: NamespaceId, name: &str) -> bool {
		self.changes
			.durable_subscription
			.is_gone(|subscription| (subscription.namespace, subscription.name.as_str()), (namespace, name))
	}
}
