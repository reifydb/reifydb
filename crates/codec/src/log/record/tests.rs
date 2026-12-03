// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::{record_length::RecordLength, *};

fn header_of(bytes: &[u8]) -> Header {
	Header::decode(bytes[..HEADER_BYTES].try_into().unwrap())
}

fn record(version: u64, index: u64, term: u64, timestamp: u64, kind: u32, payload: Vec<u8>) -> Record {
	Record::new(
		LogVersion::new(version),
		LogIndex::new(index),
		Term::new(term),
		DateTime::from_order(timestamp),
		RecordKind::new(kind),
		payload,
	)
}

#[test]
fn encode_lays_the_fields_out_at_the_documented_offsets() {
	let bytes = record(
		0x0102030405060708,
		0x2122232425262728,
		0x3132333435363738,
		0x1112131415161718,
		0x41424344,
		vec![0xaa, 0xbb],
	)
	.encode();

	assert_eq!(bytes.len(), HEADER_BYTES + 2);
	assert_eq!(&bytes[0..4], &46u32.to_le_bytes());
	assert_eq!(&bytes[8..16], &0x0102030405060708u64.to_le_bytes());
	assert_eq!(&bytes[16..24], &0x2122232425262728u64.to_le_bytes());
	assert_eq!(&bytes[24..32], &0x3132333435363738u64.to_le_bytes());
	assert_eq!(&bytes[32..40], &0x1112131415161718u64.to_le_bytes());
	assert_eq!(&bytes[40..44], &0x41424344u32.to_le_bytes());
	assert_eq!(&bytes[44..48], &0u32.to_le_bytes());
	assert_eq!(&bytes[48..50], &[0xaa, 0xbb]);
}

#[test]
fn length_counts_the_bytes_after_itself() {
	let record = record(1, 2, 3, 4, 0, vec![0u8; 100]);
	let bytes = record.encode();
	let header = header_of(&bytes);

	assert_eq!(header.length as usize, bytes.len() - 4);
	assert_eq!(header.payload_len(), Some(100));
}

#[test]
fn a_roundtrip_returns_the_payload_byte_identical() {
	let payload: Vec<u8> = (0..=255u8).collect();
	let record = record(7, 9, 11, 13, 1, payload.clone());
	let bytes = record.encode();
	let header = header_of(&bytes);

	assert!(header.verify(&bytes[HEADER_BYTES..]));
	assert_eq!(header.into_record(bytes[HEADER_BYTES..].to_vec()), record);
}

#[test]
fn a_roundtrip_returns_the_index_term_and_kind() {
	let header = header_of(&record(500, 7, 3, 1234, 1, vec![0x11, 0x22]).encode());

	assert_eq!(header.version, LogVersion::new(500));
	assert_eq!(header.index, LogIndex::new(7));
	assert_eq!(header.term, Term::new(3));
	assert_eq!(header.timestamp, DateTime::from_order(1234));
	assert_eq!(header.kind, RecordKind::new(1));
	assert_eq!(header.reserved, RESERVED);
}

#[test]
fn an_empty_payload_is_a_valid_record_and_not_a_terminator() {
	let bytes = record(3, 4, 5, 6, 0, Vec::new()).encode();
	let header = header_of(&bytes);

	assert_eq!(header.length, RecordLength::MIN.bytes());
	assert!(!header.is_end());
	assert_eq!(header.payload_len(), Some(0));
	assert!(header.verify(&[]));
}

#[test]
fn a_zeroed_header_reads_as_the_end_of_the_written_region() {
	let header = Header::decode(&[0u8; HEADER_BYTES]);

	assert!(header.is_end());
}

#[test]
fn a_flipped_payload_bit_fails_verification() {
	let mut bytes = record(1, 2, 3, 4, 0, vec![0x55; 64]).encode();
	bytes[HEADER_BYTES + 30] ^= 0x01;
	let header = header_of(&bytes);

	assert!(!header.verify(&bytes[HEADER_BYTES..]));
}

#[test]
fn a_flipped_version_bit_fails_verification() {
	let mut bytes = record(1, 2, 3, 4, 0, vec![0x55; 8]).encode();
	bytes[8] ^= 0x01;
	let header = header_of(&bytes);

	assert!(!header.verify(&bytes[HEADER_BYTES..]));
}

#[test]
fn a_flipped_timestamp_bit_fails_verification() {
	let mut bytes = record(1, 2, 3, 4, 0, vec![0x55; 8]).encode();
	bytes[32] ^= 0x01;
	let header = header_of(&bytes);

	assert!(!header.verify(&bytes[HEADER_BYTES..]));
}

#[test]
fn a_flipped_bit_anywhere_past_the_length_fails_verification() {
	for byte in 8..HEADER_BYTES {
		let mut bytes = record(1, 2, 3, 4, 1, vec![0x55; 8]).encode();
		bytes[byte] ^= 0x01;
		let header = header_of(&bytes);

		assert!(!header.verify(&bytes[HEADER_BYTES..]), "byte {byte} is outside the checksum");
	}
}

#[test]
fn a_length_below_the_minimum_has_no_payload_length() {
	for length in 1..RecordLength::MIN.bytes() {
		let mut buf = [0u8; HEADER_BYTES];
		buf[0..4].copy_from_slice(&length.to_le_bytes());

		assert_eq!(Header::decode(&buf).payload_len(), None, "length {length}");
	}
}

#[test]
fn two_records_differing_only_in_payload_have_different_checksums() {
	let a = header_of(&record(1, 2, 3, 4, 0, vec![0x00]).encode());
	let b = header_of(&record(1, 2, 3, 4, 0, vec![0x01]).encode());

	assert_ne!(a.checksum, b.checksum);
}

#[test]
fn two_records_differing_only_in_a_raft_field_have_different_checksums() {
	let base = header_of(&record(1, 2, 3, 4, 0, vec![0x00]).encode());

	assert_ne!(base.checksum, header_of(&record(1, 9, 3, 4, 0, vec![0x00]).encode()).checksum);
	assert_ne!(base.checksum, header_of(&record(1, 2, 9, 4, 0, vec![0x00]).encode()).checksum);
	assert_ne!(base.checksum, header_of(&record(1, 2, 3, 4, 9, vec![0x00]).encode()).checksum);
}

#[test]
fn encoded_len_matches_what_encode_produces() {
	for size in [0usize, 1, 511, 512, 513, 4096] {
		let record = record(1, 2, 3, 4, 0, vec![0u8; size]);

		assert_eq!(record.encoded_len(), record.encode().len());
	}
}
