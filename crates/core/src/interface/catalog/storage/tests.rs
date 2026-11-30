// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn the_type_tags_agree_with_the_wide_object_tags() {
	for storage in [
		StorageId::Table(TableId(7)),
		StorageId::View(ViewId(7)),
		StorageId::RingBuffer(RingBufferId(7)),
		StorageId::Series(SeriesId(7)),
		StorageId::Queue(QueueId(7)),
	] {
		assert_eq!(storage.type_tag(), ObjectId::from(storage).type_tag());
		assert_eq!(StorageId::from_type_tag(storage.type_tag(), storage.as_u64()), Some(storage));
	}
}

#[test]
fn the_kinds_without_rows_do_not_decode_into_a_storage_id() {
	for object in [ObjectId::vtable(7), ObjectId::dictionary(7)] {
		assert_eq!(StorageId::from_type_tag(object.type_tag(), object.as_u64()), None);
	}
}

#[test]
fn a_view_object_narrows_to_a_view_storage_id() {
	assert_eq!(StorageId::from_object(ObjectId::view(7)), Some(StorageId::View(ViewId(7))));
	assert_eq!(StorageId::from(ViewId(7)), StorageId::View(ViewId(7)));
	assert!(StorageId::View(ViewId(7)) == ViewId(7));
	assert!(StorageId::Table(TableId(7)) != ViewId(7));
}

#[test]
fn widening_to_an_object_preserves_the_kind_and_the_id() {
	assert_eq!(ObjectId::from(StorageId::Table(TableId(1))), ObjectId::Table(TableId(1)));
	assert_eq!(ObjectId::from(StorageId::View(ViewId(5))), ObjectId::View(ViewId(5)));
	assert_eq!(ObjectId::from(StorageId::RingBuffer(RingBufferId(2))), ObjectId::RingBuffer(RingBufferId(2)));
	assert_eq!(ObjectId::from(StorageId::Series(SeriesId(3))), ObjectId::Series(SeriesId(3)));
	assert_eq!(ObjectId::from(StorageId::Queue(QueueId(4))), ObjectId::Queue(QueueId(4)));
}
