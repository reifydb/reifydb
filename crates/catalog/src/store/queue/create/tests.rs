// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::TimeSource,
	interface::catalog::{
		id::object::NamespaceId,
		partition::PartitionColumn,
		queue::{Queue, QueueDispatch, QueueDone, QueueRetry, retry_attempts::RetryAttempts},
	},
};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, duration::Duration, value_type::ValueType},
};

use crate::{
	CatalogStore,
	store::queue::create::{QueueColumnToCreate, QueueToCreate},
	test_utils::ensure_test_namespace,
};

fn queue_to_create(name: &str) -> QueueToCreate {
	QueueToCreate {
		name: Fragment::internal(name),
		namespace: NamespaceId(0),
		columns: vec![QueueColumnToCreate {
			name: Fragment::internal("payload"),
			fragment: Fragment::None,
			constraint: TypeConstraint::of(ValueType::Utf8),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		}],
		partition_by: vec![PartitionColumn::stored("payload")],
		dispatch: QueueDispatch::Fifo {
			ordered_by: Some("payload".to_string()),
		},
		done: QueueDone {
			ttl: Some(Duration::from_seconds_const(604800)),
		},
		retry: QueueRetry {
			attempts: 9,
			backoff: Duration::from_seconds_const(30),
		},
		deduplicate: None,
		time: TimeSource::Processing,
	}
}

#[test]
fn test_create_queue_round_trips_every_option() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let mut to_create = queue_to_create("jobs");
	to_create.namespace = namespace.id();

	let created = CatalogStore::create_queue(&mut txn, to_create).unwrap();

	assert_eq!(created.name, "jobs");
	assert_eq!(created.namespace, namespace.id());
	assert_eq!(created.partition_by, vec![PartitionColumn::stored("payload")]);
	assert_eq!(created.ordered_by(), Some("payload"));
	assert_eq!(created.done.ttl, Some(Duration::from_seconds_const(604800)));
	assert_eq!(created.retry.attempts, 9);
	assert_eq!(created.retry.backoff, Duration::from_seconds_const(30));
	assert_eq!(created.columns.len(), 1);
	assert_eq!(created.columns[0].name, "payload");
}

#[test]
fn test_create_queue_without_optional_options() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_queue(
		&mut txn,
		QueueToCreate {
			name: Fragment::internal("plain"),
			namespace: namespace.id(),
			columns: vec![],
			partition_by: vec![],
			dispatch: QueueDispatch::Fifo {
				ordered_by: None,
			},
			done: QueueDone::default(),
			retry: QueueRetry::default(),
			deduplicate: None,
			time: TimeSource::Processing,
		},
	)
	.unwrap();

	assert!(created.partition_by.is_empty());
	assert_eq!(created.ordered_by(), None);
	assert_eq!(created.done.ttl, None);
	assert_eq!(created.retry.attempts, RetryAttempts::DEFAULT.attempts());
	assert_eq!(created.retry.backoff, Queue::RETRY_BACKOFF_DEFAULT);
}

#[test]
fn test_create_queue_duplicate_name_rejected() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let mut first = queue_to_create("jobs");
	first.namespace = namespace.id();
	CatalogStore::create_queue(&mut txn, first).unwrap();

	let mut second = queue_to_create("jobs");
	second.namespace = namespace.id();
	let err = CatalogStore::create_queue(&mut txn, second).unwrap_err();

	assert!(err.message.contains("queue"), "error should name the object kind, got: {}", err.message);
	assert!(err.message.contains("jobs"), "error should name the queue, got: {}", err.message);
}

use reifydb_transaction::transaction::Transaction;

fn to_create(namespace: NamespaceId, name: &str, time: TimeSource) -> QueueToCreate {
	QueueToCreate {
		name: Fragment::internal(name),
		namespace,
		columns: vec![],
		partition_by: vec![],
		dispatch: QueueDispatch::Fifo {
			ordered_by: None,
		},
		deduplicate: None,
		done: QueueDone::default(),
		retry: QueueRetry::default(),
		time,
	}
}

#[test]
fn a_queue_round_trips_its_populator() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created = CatalogStore::create_queue(
		&mut txn,
		to_create(
			namespace.id(),
			"jobs",
			TimeSource::Event {
				ts: "enqueued_at".to_string(),
			},
		),
	)
	.unwrap();

	assert_eq!(created.time.ts(), Some("enqueued_at"));

	let loaded = CatalogStore::find_queue(&mut Transaction::Admin(&mut txn), created.id)
		.unwrap()
		.expect("queue must be findable after creation");
	assert_eq!(
		loaded.time,
		TimeSource::Event {
			ts: "enqueued_at".to_string()
		}
	);
	assert_eq!(loaded.retry, QueueRetry::default(), "the neighbouring fields must be undisturbed");
}

#[test]
fn a_bare_queue_round_trips_as_processing() {
	let mut txn = create_test_admin_transaction();
	let namespace = ensure_test_namespace(&mut txn);

	let created =
		CatalogStore::create_queue(&mut txn, to_create(namespace.id(), "plain_jobs", TimeSource::Processing))
			.unwrap();

	assert_eq!(created.time, TimeSource::Processing);
	assert_eq!(created.time.ts(), None);
}
