// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	column_block::{ColumnBlock, ColumnBlockSource},
	durable_subscription::DurableSubscription,
	id::{
		buffer::SeriesId,
		column::ColumnBlockId,
		object::{DurableSubscriptionId, NamespaceId, ViewId},
		routine::MigrationId,
	},
	migration::Migration,
};
use reifydb_value::{
	util::hash::Hash128,
	value::{datetime::DateTime, identity::IdentityId},
};

use super::{Change, OperationType, TransactionalCatalogChanges};

#[test]
fn column_block_changes_alone_are_not_a_catalog_change() {
	let mut changes = TransactionalCatalogChanges::default();
	assert!(!changes.has_catalog_changes(), "an empty change set has no catalog change");

	changes.add_column_block_change(Change {
		pre: None,
		post: Some(ColumnBlock {
			id: ColumnBlockId(1),
			namespace: NamespaceId(1),
			source: ColumnBlockSource::Series {
				series_id: SeriesId(1),
				partition: None,
				start: 0,
				end: 1,
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_updated_at: DateTime::default(),
			stats: Vec::new(),
		}),
		op: OperationType::Create,
	});
	assert!(!changes.has_catalog_changes(), "a column block change alone must not count as a catalog change");

	changes.add_migration_change(Change {
		pre: None,
		post: Some(Migration {
			id: MigrationId(1),
			name: "m".to_string(),
			body: String::new(),
			rollback_body: None,
			hash: Hash128(0),
		}),
		op: OperationType::Create,
	});
	assert!(changes.has_catalog_changes(), "any tracked change other than a column block is a catalog change");
}

#[test]
fn savepoint_rollback_restores_a_dropped_durable_subscription() {
	let subscription = DurableSubscription {
		id: DurableSubscriptionId(1),
		namespace: NamespaceId(1),
		name: "orders_feed".to_string(),
		owner: IdentityId::root(),
		view: ViewId(7),
	};
	let mut changes = TransactionalCatalogChanges::default();
	changes.add_durable_subscription_change(Change {
		pre: None,
		post: Some(subscription.clone()),
		op: OperationType::Create,
	});

	let savepoint = changes.savepoint();
	changes.add_durable_subscription_change(Change {
		pre: Some(subscription.clone()),
		post: None,
		op: OperationType::Delete,
	});
	assert_eq!(changes.durable_subscription.len(), 2);

	changes.restore_savepoint(savepoint);

	assert_eq!(changes.durable_subscription.len(), 1, "the delete must be gone after the rollback");
	let kept = &changes.durable_subscription[0];
	assert_eq!(kept.op, OperationType::Create);
	assert_eq!(kept.post.as_ref(), Some(&subscription));
	assert_eq!(changes.log.len(), 1, "the operation log must drop the delete too");
}
