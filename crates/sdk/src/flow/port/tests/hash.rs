// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::key::operator::state::GroupStateKey;

use crate::flow::port::{
	GUEST_PORT_HASH, HOST_PORT_HASH, OPERATOR_PORT_ABI_TAG, RangePage,
	codec::{LEAF_CODEC_VERSION, PortLayout},
	hash::{SEED, fnv, mix},
};

#[test]
fn the_hash_is_fnv_1a_over_little_endian_bytes() {
	// published test vectors, so the hash cannot drift with a compiler or a target
	assert_eq!(fnv(""), 0xcbf2_9ce4_8422_2325);
	assert_eq!(fnv("a"), 0xaf63_dc4c_8601_ec8c);
	assert_eq!(fnv("foobar"), 0x8594_4171_f739_67e8);
	assert_eq!(mix(SEED, u64::from_le_bytes(*b"foobarxx")), fnv("foobarxx"));
}

#[test]
fn the_tag_moves_with_the_leaf_codec_version() {
	let tag = |version| mix(mix(HOST_PORT_HASH, GUEST_PORT_HASH), version);
	assert_eq!(OPERATOR_PORT_ABI_TAG, tag(LEAF_CODEC_VERSION));
	assert_ne!(OPERATOR_PORT_ABI_TAG, tag(LEAF_CODEC_VERSION + 1));
}

#[test]
fn a_port_struct_mixes_its_name_and_every_field() {
	let rows = <Vec<(GroupStateKey, EncodedPodRow)>>::LAYOUT;
	let resume = <Option<Bound<Vec<u8>>>>::LAYOUT;
	let expected = [fnv("rows"), rows, fnv("resume"), resume].into_iter().fold(fnv("RangePage"), mix);
	assert_eq!(RangePage::LAYOUT, expected);
}
