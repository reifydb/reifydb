// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{partitions::Partitions, *};

fn meta() -> Meta {
	Meta {
		version: FORMAT_VERSION,
		partitions: Partitions::DEFAULT.partitions(),
		segment_bytes: ByteSize::from_mib(256),
		index_interval: ByteSize::from_kib(4),
		segment_age: Duration::from_seconds_const(60),
	}
}

#[test]
fn meta_lays_its_fields_out_at_the_documented_offsets() {
	let raw = Meta {
		version: 0x01020304,
		partitions: 0x11121314,
		segment_bytes: ByteSize::from_bytes(0x2122232425262728),
		index_interval: ByteSize::from_bytes(0x3132333435363738),
		segment_age: Duration::new(0x41424344, 0x51525354, 0x1122334455).unwrap(),
	}
	.encode();

	assert_eq!(raw.len(), META_BYTES);
	assert_eq!(&raw[0..4], &MAGIC.to_le_bytes());
	assert_eq!(&raw[8..12], &0x01020304u32.to_le_bytes());
	assert_eq!(&raw[12..16], &0x11121314u32.to_le_bytes());
	assert_eq!(&raw[16..24], &0x2122232425262728u64.to_le_bytes());
	assert_eq!(&raw[24..32], &0x3132333435363738u64.to_le_bytes());
	assert_eq!(&raw[32..36], &0x41424344i32.to_le_bytes());
	assert_eq!(&raw[36..40], &0x51525354i32.to_le_bytes());
	assert_eq!(&raw[40..48], &0x1122334455i64.to_le_bytes());
}

#[test]
fn a_meta_round_trips_through_its_bytes() {
	assert_eq!(Meta::decode(&meta().encode()), Some(meta()));
}

#[test]
fn a_duration_with_a_months_component_survives_the_round_trip() {
	let with_months = Meta {
		segment_age: Duration::new(3, 2, 1).unwrap(),
		..meta()
	};

	let back = Meta::decode(&with_months.encode()).unwrap();

	assert_eq!(back.segment_age.get_months(), 3);
	assert_eq!(back.segment_age.get_days(), 2);
	assert_eq!(back.segment_age.get_nanos(), 1);
}

#[test]
fn a_foreign_file_is_refused_by_its_magic() {
	let mut raw = meta().encode();
	raw[0..4].copy_from_slice(&u32::from_le_bytes(*b"RIDX").to_le_bytes());

	assert_eq!(Meta::decode(&raw), None);
}

#[test]
fn a_flipped_bit_in_the_partition_count_is_caught_by_the_checksum() {
	let mut raw = meta().encode();
	raw[12] ^= 0x01;

	assert_eq!(Meta::decode(&raw), None);
}

#[test]
fn a_flipped_bit_in_the_segment_size_is_caught_by_the_checksum() {
	let mut raw = meta().encode();
	raw[16] ^= 0x01;

	assert_eq!(Meta::decode(&raw), None);
}

#[test]
fn an_unconstructible_duration_is_refused_rather_than_normalised() {
	let mut raw = meta().encode();
	raw[36..40].copy_from_slice(&1i32.to_le_bytes());
	raw[40..48].copy_from_slice(&(-1i64).to_le_bytes());
	let fixed = checksum(&raw[8..]);
	raw[4..8].copy_from_slice(&fixed.to_le_bytes());

	assert_eq!(Meta::decode(&raw), None);
}
