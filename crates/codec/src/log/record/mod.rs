// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod record_length;

use crc32fast::Hasher;
use record_length::RecordLength;
use reifydb_value::{reifydb_assertions, value::datetime::DateTime};

use crate::log::{LogIndex, LogVersion, RecordKind, Term};

pub const HEADER_BYTES: usize = 48;

pub const RESERVED: u32 = 0;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
	pub version: LogVersion,
	pub index: LogIndex,
	pub term: Term,
	pub timestamp: DateTime,
	pub kind: RecordKind,
	pub payload: Vec<u8>,
}

impl Record {
	pub fn new(
		version: LogVersion,
		index: LogIndex,
		term: Term,
		timestamp: DateTime,
		kind: RecordKind,
		payload: Vec<u8>,
	) -> Self {
		Self {
			version,
			index,
			term,
			timestamp,
			kind,
			payload,
		}
	}

	pub fn encoded_len(&self) -> usize {
		HEADER_BYTES + self.payload.len()
	}

	pub fn encode(&self) -> Vec<u8> {
		let length = RecordLength::MIN.bytes() as usize + self.payload.len();
		reifydb_assertions! {
			assert!(
				length <= u32::MAX as usize,
				"a payload of {} bytes overflows the four byte length field, which wraps silently and \
				 frames the record at a length no scan can follow (payload limit={})",
				self.payload.len(),
				u32::MAX as usize - RecordLength::MIN.bytes() as usize
			);
		}
		let mut out = Vec::with_capacity(HEADER_BYTES + self.payload.len());
		out.extend_from_slice(&(length as u32).to_le_bytes());
		out.extend_from_slice(&0u32.to_le_bytes());
		out.extend_from_slice(&self.version.as_u64().to_le_bytes());
		out.extend_from_slice(&self.index.as_u64().to_le_bytes());
		out.extend_from_slice(&self.term.as_u64().to_le_bytes());
		out.extend_from_slice(&self.timestamp.to_order().to_le_bytes());
		out.extend_from_slice(&self.kind.as_u32().to_le_bytes());
		out.extend_from_slice(&RESERVED.to_le_bytes());
		out.extend_from_slice(&self.payload);
		let checksum = checksum(&out[8..]);
		out[4..8].copy_from_slice(&checksum.to_le_bytes());
		out
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
	pub length: u32,
	pub checksum: u32,
	pub version: LogVersion,
	pub index: LogIndex,
	pub term: Term,
	pub timestamp: DateTime,
	pub kind: RecordKind,
	pub reserved: u32,
}

impl Header {
	pub fn decode(buf: &[u8; HEADER_BYTES]) -> Self {
		Self {
			length: u32::from_le_bytes(buf[0..4].try_into().unwrap()),
			checksum: u32::from_le_bytes(buf[4..8].try_into().unwrap()),
			version: LogVersion::new(u64::from_le_bytes(buf[8..16].try_into().unwrap())),
			index: LogIndex::new(u64::from_le_bytes(buf[16..24].try_into().unwrap())),
			term: Term::new(u64::from_le_bytes(buf[24..32].try_into().unwrap())),
			timestamp: DateTime::from_order(u64::from_le_bytes(buf[32..40].try_into().unwrap())),
			kind: RecordKind::new(u32::from_le_bytes(buf[40..44].try_into().unwrap())),
			reserved: u32::from_le_bytes(buf[44..48].try_into().unwrap()),
		}
	}

	pub fn is_end(&self) -> bool {
		self.length == 0
	}

	pub fn payload_len(&self) -> Option<usize> {
		if self.length < RecordLength::MIN.bytes() {
			return None;
		}
		Some((self.length - RecordLength::MIN.bytes()) as usize)
	}

	pub fn verify(&self, payload: &[u8]) -> bool {
		let mut hasher = Hasher::new();
		hasher.update(&self.version.as_u64().to_le_bytes());
		hasher.update(&self.index.as_u64().to_le_bytes());
		hasher.update(&self.term.as_u64().to_le_bytes());
		hasher.update(&self.timestamp.to_order().to_le_bytes());
		hasher.update(&self.kind.as_u32().to_le_bytes());
		hasher.update(&self.reserved.to_le_bytes());
		hasher.update(payload);
		hasher.finalize() == self.checksum
	}

	pub fn into_record(self, payload: Vec<u8>) -> Record {
		Record {
			version: self.version,
			index: self.index,
			term: self.term,
			timestamp: self.timestamp,
			kind: self.kind,
			payload,
		}
	}
}

fn checksum(bytes: &[u8]) -> u32 {
	let mut hasher = Hasher::new();
	hasher.update(bytes);
	hasher.finalize()
}

#[cfg(test)]
mod tests;
