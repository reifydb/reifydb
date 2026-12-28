// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	bytes::{EncodedBytes, SHAPE_HEADER_SIZE, write_storage_time},
	shape::{RowFamily, RowShape},
};
use reifydb_core::event::catalog::AccessScope;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column_block::{ColumnBlock, ColumnBlockSource},
		durable_subscription::DurableSubscription,
		id::{
			buffer::SeriesId,
			column::ColumnBlockId,
			object::{DurableSubscriptionId, NamespaceId, TableId, ViewId},
			routine::MigrationId,
		},
		migration::Migration,
		object::ObjectId,
	},
};
use reifydb_value::{
	util::{cowvec::CowVec, hash::Hash128},
	value::{datetime::DateTime, identity::IdentityId},
};

use super::{Change, EventTimeAdvance, TransactionalCatalogChanges, entry::OperationType, operation::Operation};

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
				series_id: SeriesId::persistent(1),
				partition: None,
				start: 0,
				end: 1,
			},
			row_count: 0,
			partition_values: Vec::new(),
			newest_time: DateTime::default(),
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

fn timed_row(millis: i64) -> EncodedBytes {
	let mut bytes = vec![0; SHAPE_HEADER_SIZE];
	write_storage_time(&mut bytes, DateTime::from_millis(millis));
	EncodedBytes(CowVec::new(bytes))
}

fn event() -> TimeSource {
	TimeSource::Event {
		ts: "ts".to_string(),
	}
}

#[test]
fn an_event_time_advance_carries_the_newest_time_of_the_write_not_its_last_row() {
	// A watermark taken from the last row falls back whenever a write is out of order, and rows it passed revive.
	let shape = RowShape::testing(RowFamily::Table, &[]);
	let rows = [timed_row(5_000), timed_row(9_000), timed_row(7_000)];

	let advance = EventTimeAdvance::of(ObjectId::table(TableId::persistent(1)), &event(), &shape, &rows);

	assert_eq!(
		advance,
		Some(EventTimeAdvance {
			object: ObjectId::table(TableId::persistent(1)),
			newest: DateTime::from_millis(9_000),
		})
	);
}

#[test]
fn a_processing_object_never_advances_event_time() {
	// Its now is the wall clock, so a pushed advance would give it a second, conflicting floor.
	let shape = RowShape::testing(RowFamily::Table, &[]);
	let rows = [timed_row(5_000)];

	assert_eq!(
		EventTimeAdvance::of(ObjectId::table(TableId::persistent(1)), &TimeSource::Processing, &shape, &rows),
		None
	);
}

#[test]
fn an_empty_write_advances_nothing() {
	// An empty write has no time, and inventing one would move the watermark to the epoch or a stale value.
	let shape = RowShape::testing(RowFamily::Table, &[]);

	assert_eq!(EventTimeAdvance::of(ObjectId::table(TableId::persistent(1)), &event(), &shape, &[]), None);
}

#[test]
fn savepoint_rollback_forgets_the_operations_of_a_policy_created_after_it() {
	// The operations must be cut back with the policy, otherwise the commit caches them for a policy that is not
	// there.
	let mut changes = TransactionalCatalogChanges::default();
	changes.policy_operations.push((1, Vec::new()));

	let savepoint = changes.savepoint();
	changes.policy_operations.push((2, Vec::new()));
	changes.restore_savepoint(savepoint);

	assert_eq!(changes.policy_operations.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [1]);
}

fn scope_of(operations: impl IntoIterator<Item = Operation>) -> Option<AccessScope> {
	let mut changes = TransactionalCatalogChanges::default();
	changes.log.extend(operations);
	changes.access_scope()
}

#[test]
fn a_change_to_a_role_or_an_attribute_that_goes_away_concerns_everyone() {
	// Holders of a dropped role would keep its rights on every open subscription.
	for operation in [
		Operation::Role {
			id: 1,
			op: OperationType::Create,
		},
		Operation::Role {
			id: 1,
			op: OperationType::Delete,
		},
		Operation::IdentityAttribute {
			id: 1,
			op: OperationType::Delete,
		},
	] {
		assert_eq!(scope_of([operation.clone()]), Some(AccessScope::Everyone), "{operation:?}");
	}
}

#[test]
fn a_change_to_one_user_concerns_only_that_user() {
	let user = IdentityId::root();
	for operation in [
		Operation::GrantedRole {
			identity: user,
			role: 1,
			op: OperationType::Create,
		},
		Operation::GrantedRole {
			identity: user,
			role: 1,
			op: OperationType::Delete,
		},
		Operation::IdentityAttributeValue {
			identity: user,
			attribute: 1,
			op: OperationType::Update,
		},
		Operation::Identity {
			id: user,
			op: OperationType::Update,
		},
		Operation::Identity {
			id: user,
			op: OperationType::Delete,
		},
	] {
		assert_eq!(scope_of([operation.clone()]), Some(AccessScope::Identities(vec![user])), "{operation:?}");
	}
}

#[test]
fn a_new_user_and_the_first_login_concern_nobody() {
	// Every signup would otherwise end the subscriptions of all clients.
	let user = IdentityId::root();
	let signup = [
		Operation::Identity {
			id: user,
			op: OperationType::Create,
		},
		Operation::IdentityAttribute {
			id: 1,
			op: OperationType::Create,
		},
		Operation::IdentityAttributeValue {
			identity: user,
			attribute: 1,
			op: OperationType::Create,
		},
		Operation::GrantedRole {
			identity: user,
			role: 1,
			op: OperationType::Create,
		},
		Operation::Authentication {
			id: 1,
			op: OperationType::Create,
		},
	];
	assert_eq!(scope_of(signup), None);
	assert_eq!(scope_of([]), None);
}

#[test]
fn everyone_wins_over_single_users_and_a_user_is_named_once() {
	let user = IdentityId::root();
	let grant = Operation::GrantedRole {
		identity: user,
		role: 1,
		op: OperationType::Create,
	};
	assert_eq!(scope_of([grant.clone(), grant.clone()]), Some(AccessScope::Identities(vec![user])));
	let role = Operation::Role {
		id: 1,
		op: OperationType::Create,
	};
	assert_eq!(scope_of([grant, role]), Some(AccessScope::Everyone));
}
