// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;

use super::OutputWatermarkKey;
use crate::{
	interface::catalog::{id::object::ViewId, object::ObjectId},
	key::KeyTag,
};

#[test]
fn test_encode_decode() {
	let key = OutputWatermarkKey {
		object: ObjectId::View(ViewId(0xABCD)),
	};
	let encoded = key.encode();
	let decoded = OutputWatermarkKey::decode(&encoded).unwrap();

	assert_eq!(decoded.object, ObjectId::View(ViewId(0xABCD)));
	assert_eq!(key, decoded);
}

#[test]
fn the_tag_byte_is_the_inverted_kind() {
	let encoded = OutputWatermarkKey::encoded(ObjectId::View(ViewId(1)));

	assert_eq!(encoded.as_slice()[0], !(KeyTag::OutputWatermark as u8));
}

#[test]
fn a_key_of_another_kind_never_decodes_as_an_output_watermark() {
	let mut foreign = OutputWatermarkKey::encoded(ObjectId::View(ViewId(1))).as_slice().to_vec();
	foreign[0] = !(KeyTag::FlowEdgeByFlow as u8);

	assert!(OutputWatermarkKey::decode(&EncodedKey::new(foreign)).is_none());
}

#[test]
fn every_object_kind_round_trips_under_the_one_output_watermark_tag() {
	for object in [
		ObjectId::table(1),
		ObjectId::View(ViewId(2)),
		ObjectId::series(3),
		ObjectId::ringbuffer(4),
		ObjectId::queue(5),
	] {
		let encoded = OutputWatermarkKey::encoded(object);

		assert_eq!(
			encoded.as_slice()[0],
			!(KeyTag::OutputWatermark as u8),
			"{:?} encoded under a foreign tag",
			object
		);
		assert_eq!(OutputWatermarkKey::decode(&encoded).unwrap().object, object);
	}
}

#[test]
fn test_order_preserving_within_same_object_kind() {
	let key1 = OutputWatermarkKey {
		object: ObjectId::table(1),
	};
	let key2 = OutputWatermarkKey {
		object: ObjectId::table(2),
	};

	let encoded1 = key1.encode();
	let encoded2 = key2.encode();

	assert!(encoded2 < encoded1, "ordering not preserved");
}
