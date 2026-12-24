// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::{Column, ColumnIndex},
		id::column::ColumnId,
	},
};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::*;

fn create_test_ringbuffer(id: RingBufferId, namespace: NamespaceId, name: &str) -> RingBuffer {
	RingBuffer {
		id,
		namespace,
		name: name.to_string(),
		columns: vec![
			Column {
				id: ColumnId(1),
				name: "id".to_string(),
				constraint: TypeConstraint::of(ValueType::Int32),
				properties: vec![],
				index: ColumnIndex(0),
				auto_increment: true,
				dictionary_id: None,
			},
			Column {
				id: ColumnId(2),
				name: "data".to_string(),
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				index: ColumnIndex(1),
				auto_increment: false,
				dictionary_id: None,
			},
		],
		row_shape: RowShapeId(1),
		capacity: 1000,
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

#[test]
fn test_set_and_find_ringbuffer() {
	let catalog = CatalogCache::new();
	let rb_id = RingBufferId::persistent(1);
	let namespace_id = NamespaceId::SYSTEM;
	let ringbuffer = create_test_ringbuffer(rb_id, namespace_id, "test_rb");

	catalog.set_ringbuffer(rb_id, CommitVersion(1), Some(ringbuffer.clone()));

	let found = catalog.find_ringbuffer_at(rb_id, CommitVersion(1));
	assert_eq!(found, Some(ringbuffer.clone()));

	let found = catalog.find_ringbuffer_at(rb_id, CommitVersion(5));
	assert_eq!(found, Some(ringbuffer));

	let found = catalog.find_ringbuffer_at(rb_id, CommitVersion(0));
	assert_eq!(found, None);
}

#[test]
fn test_find_ringbuffer_by_name() {
	let catalog = CatalogCache::new();
	let rb_id = RingBufferId::persistent(1);
	let namespace_id = NamespaceId::SYSTEM;
	let ringbuffer = create_test_ringbuffer(rb_id, namespace_id, "named_rb");

	catalog.set_ringbuffer(rb_id, CommitVersion(1), Some(ringbuffer.clone()));

	let found = catalog.find_ringbuffer_by_name_at(namespace_id, "named_rb", CommitVersion(1));
	assert_eq!(found, Some(ringbuffer));

	let found = catalog.find_ringbuffer_by_name_at(namespace_id, "wrong_name", CommitVersion(1));
	assert_eq!(found, None);

	let found = catalog.find_ringbuffer_by_name_at(NamespaceId::DEFAULT, "named_rb", CommitVersion(1));
	assert_eq!(found, None);
}

#[test]
fn test_ringbuffer_rename() {
	let catalog = CatalogCache::new();
	let rb_id = RingBufferId::persistent(1);
	let namespace_id = NamespaceId::SYSTEM;

	let rb_v1 = create_test_ringbuffer(rb_id, namespace_id, "old_name");
	catalog.set_ringbuffer(rb_id, CommitVersion(1), Some(rb_v1.clone()));

	assert!(catalog.find_ringbuffer_by_name_at(namespace_id, "old_name", CommitVersion(1)).is_some());
	assert!(catalog.find_ringbuffer_by_name_at(namespace_id, "new_name", CommitVersion(1)).is_none());

	let mut rb_v2 = rb_v1.clone();
	rb_v2.name = "new_name".to_string();
	catalog.set_ringbuffer(rb_id, CommitVersion(2), Some(rb_v2.clone()));

	assert!(catalog.find_ringbuffer_by_name_at(namespace_id, "old_name", CommitVersion(2)).is_none());

	assert_eq!(catalog.find_ringbuffer_by_name_at(namespace_id, "new_name", CommitVersion(2)), Some(rb_v2.clone()));

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(1)), Some(rb_v1));

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(2)), Some(rb_v2));
}

#[test]
fn test_ringbuffer_deletion() {
	let catalog = CatalogCache::new();
	let rb_id = RingBufferId::persistent(1);
	let namespace_id = NamespaceId::SYSTEM;

	let ringbuffer = create_test_ringbuffer(rb_id, namespace_id, "deletable_rb");
	catalog.set_ringbuffer(rb_id, CommitVersion(1), Some(ringbuffer.clone()));

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(1)), Some(ringbuffer.clone()));
	assert!(catalog.find_ringbuffer_by_name_at(namespace_id, "deletable_rb", CommitVersion(1)).is_some());

	catalog.set_ringbuffer(rb_id, CommitVersion(2), None);

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(2)), None);
	assert!(catalog.find_ringbuffer_by_name_at(namespace_id, "deletable_rb", CommitVersion(2)).is_none());

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(1)), Some(ringbuffer));
}

#[test]
fn test_find_latest_ringbuffer() {
	let catalog = CatalogCache::new();
	let rb_id = RingBufferId::persistent(1);
	let namespace_id = NamespaceId::SYSTEM;

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(u64::MAX)), None);

	let rb_v1 = create_test_ringbuffer(rb_id, namespace_id, "rb_v1");
	let mut rb_v2 = rb_v1.clone();
	rb_v2.name = "rb_v2".to_string();

	catalog.set_ringbuffer(rb_id, CommitVersion(10), Some(rb_v1));
	catalog.set_ringbuffer(rb_id, CommitVersion(20), Some(rb_v2.clone()));

	assert_eq!(catalog.find_ringbuffer_at(rb_id, CommitVersion(u64::MAX)), Some(rb_v2));
}

#[test]
fn test_find_latest_ringbuffer_by_name() {
	let catalog = CatalogCache::new();
	let namespace_id = NamespaceId::SYSTEM;
	let rb_id = RingBufferId::persistent(1);

	assert_eq!(catalog.find_ringbuffer_by_name_at(namespace_id, "test_rb", CommitVersion(u64::MAX)), None);

	let rb_v1 = create_test_ringbuffer(rb_id, namespace_id, "test_rb");
	let mut rb_v2 = rb_v1.clone();
	rb_v2.name = "renamed_rb".to_string();

	catalog.set_ringbuffer(rb_id, CommitVersion(10), Some(rb_v1));
	catalog.set_ringbuffer(rb_id, CommitVersion(20), Some(rb_v2.clone()));

	assert_eq!(catalog.find_ringbuffer_by_name_at(namespace_id, "test_rb", CommitVersion(u64::MAX)), None);

	assert_eq!(
		catalog.find_ringbuffer_by_name_at(namespace_id, "renamed_rb", CommitVersion(u64::MAX)),
		Some(rb_v2)
	);
}
