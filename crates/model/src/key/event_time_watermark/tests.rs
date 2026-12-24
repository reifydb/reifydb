// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;

use super::EventTimeWatermarkKey;
use crate::{
	interface::catalog::{
		id::{
			buffer::{RingBufferId, SeriesId},
			object::{TableId, ViewId},
		},
		object::ObjectId,
	},
	key::{KeyTag, output_watermark::OutputWatermarkKey},
};

#[test]
fn an_event_time_watermark_key_round_trips_through_its_encoding() {
	// A lossy key hydrates a saved watermark onto the wrong object.
	let key = EventTimeWatermarkKey::new(ObjectId::table(TableId::persistent(0xABCD)));

	assert_eq!(EventTimeWatermarkKey::decode(&key.encode()).unwrap(), key);
}

#[test]
fn the_tag_byte_is_the_inverted_kind() {
	let encoded = EventTimeWatermarkKey::encoded(ObjectId::table(TableId::persistent(1)));

	assert_eq!(encoded.as_slice()[0], !(KeyTag::EventTimeWatermark as u8));
}

#[test]
fn every_object_kind_round_trips_under_the_one_event_time_watermark_tag() {
	// Tables, series and ring buffers all age by event time, so none may land under a foreign tag.
	for object in [
		ObjectId::table(TableId::persistent(1)),
		ObjectId::View(ViewId(2)),
		ObjectId::series(SeriesId::persistent(3)),
		ObjectId::ringbuffer(RingBufferId::persistent(4)),
		ObjectId::queue(5),
	] {
		let encoded = EventTimeWatermarkKey::encoded(object);

		assert_eq!(
			encoded.as_slice()[0],
			!(KeyTag::EventTimeWatermark as u8),
			"{object:?} under a foreign tag"
		);
		assert_eq!(EventTimeWatermarkKey::decode(&encoded).unwrap().object, object);
	}
}

#[test]
fn an_event_time_watermark_never_decodes_as_an_output_watermark_or_back() {
	// The flow and the lifecycle own one range each, so either reading the other's row corrupts its watermark.
	let event = EventTimeWatermarkKey::encoded(ObjectId::table(TableId::persistent(1)));
	let output = OutputWatermarkKey::encoded(ObjectId::table(TableId::persistent(1)));

	assert_ne!(event, output);
	assert!(OutputWatermarkKey::decode(&event).is_none());
	assert!(EventTimeWatermarkKey::decode(&output).is_none());
}

#[test]
fn a_key_of_another_kind_never_decodes_as_an_event_time_watermark() {
	let mut foreign = EventTimeWatermarkKey::encoded(ObjectId::table(TableId::persistent(1))).as_slice().to_vec();
	foreign[0] = !(KeyTag::NamespaceTest as u8);

	assert!(EventTimeWatermarkKey::decode(&EncodedKey::new(foreign)).is_none());
}

#[test]
fn keys_of_one_kind_keep_the_object_order_of_the_other_watermark_key() {
	// A full scan must page the same way under both watermark keys, or a paged hydrate skips or repeats a row.
	let event = (
		EventTimeWatermarkKey::encoded(ObjectId::table(TableId::persistent(1))),
		EventTimeWatermarkKey::encoded(ObjectId::table(TableId::persistent(2))),
	);
	let output = (
		OutputWatermarkKey::encoded(ObjectId::table(TableId::persistent(1))),
		OutputWatermarkKey::encoded(ObjectId::table(TableId::persistent(2))),
	);

	assert_eq!(event.0 < event.1, output.0 < output.1);
}
