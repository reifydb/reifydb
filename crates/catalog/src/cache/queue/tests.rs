// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::queue::{QueueDispatch, QueueDone, QueueRetry},
};

use super::*;

fn queue(id: QueueId, namespace: NamespaceId, name: &str) -> Queue {
	Queue {
		id,
		namespace,
		name: name.to_string(),
		columns: vec![],
		row_shape: RowShapeId(1),
		partition_by: vec![],
		dispatch: QueueDispatch::Fifo {
			ordered_by: None,
		},
		done: QueueDone::default(),
		retry: QueueRetry::default(),
		time: TimeSource::Processing,
		deduplicate: None,
	}
}

#[test]
fn test_set_and_find_queue_at_version() {
	let cache = CatalogCache::new();
	let id = QueueId(1);
	let created = queue(id, NamespaceId::SYSTEM, "jobs");

	cache.set_queue(id, CommitVersion(1), Some(created.clone()));

	assert_eq!(cache.find_queue_at(id, CommitVersion(1)), Some(created.clone()));
	assert_eq!(cache.find_queue_at(id, CommitVersion(5)), Some(created));
	assert_eq!(cache.find_queue_at(id, CommitVersion(0)), None);
}

#[test]
fn test_find_queue_by_name_is_namespace_scoped() {
	let cache = CatalogCache::new();
	let id = QueueId(1);
	let created = queue(id, NamespaceId::SYSTEM, "jobs");

	cache.set_queue(id, CommitVersion(1), Some(created.clone()));

	assert_eq!(cache.find_queue_by_name_at(NamespaceId::SYSTEM, "jobs", CommitVersion(1)), Some(created));
	assert_eq!(cache.find_queue_by_name_at(NamespaceId::SYSTEM, "other", CommitVersion(1)), None);
	assert_eq!(cache.find_queue_by_name_at(NamespaceId::DEFAULT, "jobs", CommitVersion(1)), None);
}

#[test]
fn test_deleted_queue_releases_its_name() {
	let cache = CatalogCache::new();
	let id = QueueId(1);
	let created = queue(id, NamespaceId::SYSTEM, "jobs");

	cache.set_queue(id, CommitVersion(1), Some(created.clone()));
	cache.set_queue(id, CommitVersion(2), None);

	assert_eq!(cache.find_queue_at(id, CommitVersion(2)), None);
	assert_eq!(cache.find_queue_by_name_at(NamespaceId::SYSTEM, "jobs", CommitVersion(2)), None);
	assert_eq!(cache.find_queue_at(id, CommitVersion(1)), Some(created));
}
