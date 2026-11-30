// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn a_slot_lays_its_fields_out_at_the_documented_offsets() {
	let raw = State {
		term: Term::new(0x0102030405060708),
		voted_for: Some(NodeId::new(0x1112131415161718)),
		commit_index: LogIndex::new(0x2122232425262728),
		snapshot_index: LogIndex::new(0x4142434445464748),
		snapshot_term: Term::new(0x5152535455565758),
	}
	.encode(VoteSeq::new(0x3132333435363738));

	assert_eq!(raw.len(), SLOT_BYTES);
	assert_eq!(&raw[0..4], &MAGIC.to_le_bytes());
	assert_eq!(&raw[8..16], &0x3132333435363738u64.to_le_bytes());
	assert_eq!(&raw[16..24], &0x0102030405060708u64.to_le_bytes());
	assert_eq!(&raw[24..32], &0x1112131415161718u64.to_le_bytes());
	assert_eq!(&raw[32..40], &0x2122232425262728u64.to_le_bytes());
	assert_eq!(&raw[40..48], &0x4142434445464748u64.to_le_bytes());
	assert_eq!(&raw[48..56], &0x5152535455565758u64.to_le_bytes());
}

#[test]
fn no_vote_encodes_as_the_sentinel_and_decodes_back_to_none() {
	let raw = State::EMPTY.encode(VoteSeq::FIRST);

	assert_eq!(&raw[24..32], &NONE.to_le_bytes());
	assert_eq!(State::decode(&raw).unwrap().0.voted_for, None);
}
