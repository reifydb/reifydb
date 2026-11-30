// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn the_type_tags_are_contiguous_and_pinned_to_their_on_disk_bytes() {
	assert_eq!(ObjectId::Table(TableId(1)).type_tag(), 0x01);
	assert_eq!(ObjectId::View(ViewId(1)).type_tag(), 0x02);
	assert_eq!(ObjectId::TableVirtual(VTableId(1)).type_tag(), 0x03);
	assert_eq!(ObjectId::RingBuffer(RingBufferId(1)).type_tag(), 0x04);
	assert_eq!(ObjectId::Dictionary(DictionaryId(1)).type_tag(), 0x05);
	assert_eq!(ObjectId::Series(SeriesId(1)).type_tag(), 0x06);
	assert_eq!(ObjectId::Queue(QueueId(1)).type_tag(), 0x07);
}

#[test]
fn a_tag_outside_the_assigned_range_is_rejected_rather_than_mapped_to_a_neighbour() {
	assert_eq!(ObjectId::from_type_tag(0x00, 42), None);
	assert_eq!(ObjectId::from_type_tag(0x08, 42), None);
	assert_eq!(ObjectId::from_type_tag(0xff, 42), None);
}

#[test]
fn every_variant_survives_a_tag_round_trip_as_the_same_kind() {
	let objects = [
		ObjectId::Table(TableId(7)),
		ObjectId::View(ViewId(7)),
		ObjectId::TableVirtual(VTableId(7)),
		ObjectId::RingBuffer(RingBufferId(7)),
		ObjectId::Dictionary(DictionaryId(7)),
		ObjectId::Series(SeriesId(7)),
		ObjectId::Queue(QueueId(7)),
	];

	for object in objects {
		assert_eq!(ObjectId::from_type_tag(object.type_tag(), object.as_u64()), Some(object));
	}
}
