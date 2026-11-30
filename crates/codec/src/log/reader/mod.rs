// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crc32fast::Hasher;

use crate::log::LogVersion;

pub const HINT_BYTES: usize = 16;

pub const MAGIC: u32 = u32::from_le_bytes(*b"RRDR");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hint {
	pub version: LogVersion,
}

impl Hint {
	pub fn new(version: LogVersion) -> Self {
		Self {
			version,
		}
	}

	pub fn encode(&self) -> [u8; HINT_BYTES] {
		let mut out = [0u8; HINT_BYTES];
		out[0..4].copy_from_slice(&MAGIC.to_le_bytes());
		out[8..16].copy_from_slice(&self.version.as_u64().to_le_bytes());
		let checksum = checksum(&out[8..]);
		out[4..8].copy_from_slice(&checksum.to_le_bytes());
		out
	}

	pub fn decode(buf: &[u8; HINT_BYTES]) -> Option<Self> {
		if u32::from_le_bytes(buf[0..4].try_into().unwrap()) != MAGIC {
			return None;
		}
		if u32::from_le_bytes(buf[4..8].try_into().unwrap()) != checksum(&buf[8..]) {
			return None;
		}
		Some(Self {
			version: LogVersion::new(u64::from_le_bytes(buf[8..16].try_into().unwrap())),
		})
	}
}

fn checksum(bytes: &[u8]) -> u32 {
	let mut hasher = Hasher::new();
	hasher.update(bytes);
	hasher.finalize()
}

#[cfg(test)]
mod tests;
