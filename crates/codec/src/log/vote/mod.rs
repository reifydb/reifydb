// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crc32fast::Hasher;

use crate::log::{LogIndex, NodeId, Term, VoteSeq};

pub const SLOT_BYTES: usize = 56;

pub const SLOTS: usize = 2;

pub const FILE_BYTES: usize = SLOT_BYTES;

pub const MAGIC: u32 = u32::from_le_bytes(*b"RVOT");

pub const NONE: u64 = u64::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct State {
	pub term: Term,
	pub voted_for: Option<NodeId>,
	pub commit_index: LogIndex,
	pub snapshot_index: LogIndex,
	pub snapshot_term: Term,
}

impl State {
	pub const EMPTY: Self = Self {
		term: Term::ZERO,
		voted_for: None,
		commit_index: LogIndex::ZERO,
		snapshot_index: LogIndex::ZERO,
		snapshot_term: Term::ZERO,
	};

	pub fn encode(&self, seq: VoteSeq) -> [u8; SLOT_BYTES] {
		let mut out = [0u8; SLOT_BYTES];
		out[0..4].copy_from_slice(&MAGIC.to_le_bytes());
		out[8..16].copy_from_slice(&seq.as_u64().to_le_bytes());
		out[16..24].copy_from_slice(&self.term.as_u64().to_le_bytes());
		out[24..32].copy_from_slice(&voted_for_bits(self.voted_for).to_le_bytes());
		out[32..40].copy_from_slice(&self.commit_index.as_u64().to_le_bytes());
		out[40..48].copy_from_slice(&self.snapshot_index.as_u64().to_le_bytes());
		out[48..56].copy_from_slice(&self.snapshot_term.as_u64().to_le_bytes());
		let checksum = checksum(&out[8..]);
		out[4..8].copy_from_slice(&checksum.to_le_bytes());
		out
	}

	pub fn decode(buf: &[u8; SLOT_BYTES]) -> Option<(Self, VoteSeq)> {
		if u32::from_le_bytes(buf[0..4].try_into().unwrap()) != MAGIC {
			return None;
		}
		if u32::from_le_bytes(buf[4..8].try_into().unwrap()) != checksum(&buf[8..]) {
			return None;
		}
		let state = Self {
			term: Term::new(u64::from_le_bytes(buf[16..24].try_into().unwrap())),
			voted_for: voted_for_of(u64::from_le_bytes(buf[24..32].try_into().unwrap())),
			commit_index: LogIndex::new(u64::from_le_bytes(buf[32..40].try_into().unwrap())),
			snapshot_index: LogIndex::new(u64::from_le_bytes(buf[40..48].try_into().unwrap())),
			snapshot_term: Term::new(u64::from_le_bytes(buf[48..56].try_into().unwrap())),
		};
		Some((state, VoteSeq::new(u64::from_le_bytes(buf[8..16].try_into().unwrap()))))
	}
}

fn voted_for_bits(voted_for: Option<NodeId>) -> u64 {
	match voted_for {
		Some(node) => node.as_u64(),
		None => NONE,
	}
}

fn voted_for_of(bits: u64) -> Option<NodeId> {
	if bits == NONE {
		None
	} else {
		Some(NodeId::new(bits))
	}
}

fn checksum(bytes: &[u8]) -> u32 {
	let mut hasher = Hasher::new();
	hasher.update(bytes);
	hasher.finalize()
}

#[cfg(test)]
mod tests;
