// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn a_hint_lays_its_fields_out_at_the_documented_offsets() {
	let raw = Hint::new(LogVersion::new(0x0102030405060708)).encode();

	assert_eq!(raw.len(), HINT_BYTES);
	assert_eq!(&raw[0..4], &MAGIC.to_le_bytes());
	assert_eq!(&raw[4..8], &0xa5cced25u32.to_le_bytes());
	assert_eq!(&raw[8..16], &0x0102030405060708u64.to_le_bytes());
}

#[test]
fn a_hint_round_trips_through_its_bytes() {
	let hint = Hint::new(LogVersion::new(4096));

	assert_eq!(Hint::decode(&hint.encode()), Some(hint));
}

#[test]
fn a_hint_of_all_zeros_does_not_decode() {
	assert_eq!(Hint::decode(&[0u8; HINT_BYTES]), None);
}

#[test]
fn a_flipped_bit_anywhere_in_the_version_is_caught_by_the_checksum() {
	for at in 8..HINT_BYTES {
		let mut raw = Hint::new(LogVersion::new(500_000)).encode();
		raw[at] ^= 0x01;

		assert_eq!(Hint::decode(&raw), None, "a flip at byte {at} decoded anyway");
	}
}

#[test]
fn a_flipped_bit_in_the_reserved_word_is_caught_too() {
	for at in 4..8 {
		let mut raw = Hint::new(LogVersion::new(500_000)).encode();
		raw[at] ^= 0x01;

		assert_eq!(Hint::decode(&raw), None, "a flip at byte {at} decoded anyway");
	}
}

#[test]
fn a_foreign_file_is_refused_by_its_magic() {
	let mut raw = Hint::new(LogVersion::new(7)).encode();
	raw[0..4].copy_from_slice(&u32::from_le_bytes(*b"RIDX").to_le_bytes());

	assert_eq!(Hint::decode(&raw), None);
}
