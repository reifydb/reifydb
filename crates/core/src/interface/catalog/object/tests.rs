// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn the_type_tags_are_contiguous_and_pinned_to_their_on_disk_bytes() {
	assert_eq!(ObjectId::Table(TableId::persistent(1)).type_tag(), 0x01);
	assert_eq!(ObjectId::View(ViewId(1)).type_tag(), 0x02);
	assert_eq!(ObjectId::TableVirtual(VTableId(1)).type_tag(), 0x03);
	assert_eq!(ObjectId::RingBuffer(RingBufferId::persistent(1)).type_tag(), 0x04);
	assert_eq!(ObjectId::Dictionary(DictionaryId(1)).type_tag(), 0x05);
	assert_eq!(ObjectId::Series(SeriesId::persistent(1)).type_tag(), 0x06);
	assert_eq!(ObjectId::Queue(QueueId(1)).type_tag(), 0x07);
}

#[test]
fn a_tag_outside_the_assigned_range_is_rejected_rather_than_mapped_to_a_neighbour() {
	assert_eq!(ObjectId::from_type_tag(0x00, 42), None);
	assert_eq!(ObjectId::from_type_tag(0x0B, 42), None);
	assert_eq!(ObjectId::from_type_tag(0xff, 42), None);
}

#[test]
fn every_variant_survives_a_tag_round_trip_as_the_same_kind() {
	let objects = [
		ObjectId::Table(TableId::persistent(7)),
		ObjectId::View(ViewId(7)),
		ObjectId::TableVirtual(VTableId(7)),
		ObjectId::RingBuffer(RingBufferId::persistent(7)),
		ObjectId::Dictionary(DictionaryId(7)),
		ObjectId::Series(SeriesId::persistent(7)),
		ObjectId::Queue(QueueId(7)),
	];

	for object in objects {
		assert_eq!(ObjectId::from_type_tag(object.type_tag(), object.as_u64()), Some(object));
	}
}

#[test]
fn a_persistent_id_keeps_its_type_tag() {
	// Without the old tags every persistent key changes its bytes and stored rows are no longer found.
	assert_eq!(ObjectId::Table(TableId::persistent(1)).type_tag(), 0x01);
	assert_eq!(ObjectId::RingBuffer(RingBufferId::persistent(1)).type_tag(), 0x04);
	assert_eq!(ObjectId::Series(SeriesId::persistent(1)).type_tag(), 0x06);
}

#[test]
fn a_volatile_id_gets_its_own_type_tag_and_decodes_back_volatile() {
	// Without its own tag a volatile key is indistinguishable from a persistent one once encoded.
	let table = ObjectId::Table(TableId::volatile(7));
	let ringbuffer = ObjectId::RingBuffer(RingBufferId::volatile(7));
	let series = ObjectId::Series(SeriesId::volatile(7));
	assert_eq!(table.type_tag(), 0x08);
	assert_eq!(ringbuffer.type_tag(), 0x09);
	assert_eq!(series.type_tag(), 0x0A);
	assert_eq!(ObjectId::from_type_tag(0x08, 7), Some(table));
	assert_eq!(ObjectId::from_type_tag(0x09, 7), Some(ringbuffer));
	assert_eq!(ObjectId::from_type_tag(0x0A, 7), Some(series));
}

#[test]
fn next_and_prev_keep_the_durability() {
	// Without the copy the end bound of a volatile range lands in the persistent type byte.
	for object in [
		ObjectId::Table(TableId::volatile(7)),
		ObjectId::RingBuffer(RingBufferId::volatile(7)),
		ObjectId::Series(SeriesId::volatile(7)),
	] {
		assert_eq!(object.next().type_tag(), object.type_tag());
		assert_eq!(object.prev().type_tag(), object.type_tag());
		assert_eq!(object.next().as_u64(), 8);
		assert_eq!(object.prev().as_u64(), 6);
	}
	assert_eq!(ObjectId::Table(TableId::persistent(7)).next(), ObjectId::Table(TableId::persistent(8)));
}
