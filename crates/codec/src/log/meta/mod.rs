// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crc32fast::Hasher;
use reifydb_value::{byte_size::ByteSize, value::duration::Duration};

pub const META_BYTES: usize = 48;

pub const MAGIC: u32 = u32::from_le_bytes(*b"RMET");

pub const FORMAT_VERSION: u32 = 2;

pub const DEFAULT_PARTITIONS: u32 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta {
	pub version: u32,
	pub partitions: u32,
	pub segment_bytes: ByteSize,
	pub index_interval: ByteSize,
	pub segment_age: Duration,
}

impl Meta {
	pub fn encode(&self) -> [u8; META_BYTES] {
		let mut out = [0u8; META_BYTES];
		out[0..4].copy_from_slice(&MAGIC.to_le_bytes());
		out[8..12].copy_from_slice(&self.version.to_le_bytes());
		out[12..16].copy_from_slice(&self.partitions.to_le_bytes());
		out[16..24].copy_from_slice(&self.segment_bytes.as_bytes().to_le_bytes());
		out[24..32].copy_from_slice(&self.index_interval.as_bytes().to_le_bytes());
		out[32..36].copy_from_slice(&self.segment_age.get_months().to_le_bytes());
		out[36..40].copy_from_slice(&self.segment_age.get_days().to_le_bytes());
		out[40..48].copy_from_slice(&self.segment_age.get_nanos().to_le_bytes());
		let checksum = checksum(&out[8..]);
		out[4..8].copy_from_slice(&checksum.to_le_bytes());
		out
	}

	pub fn decode(buf: &[u8; META_BYTES]) -> Option<Self> {
		if u32::from_le_bytes(buf[0..4].try_into().unwrap()) != MAGIC {
			return None;
		}
		if u32::from_le_bytes(buf[4..8].try_into().unwrap()) != checksum(&buf[8..]) {
			return None;
		}
		let segment_age = Duration::new(
			i32::from_le_bytes(buf[32..36].try_into().unwrap()),
			i32::from_le_bytes(buf[36..40].try_into().unwrap()),
			i64::from_le_bytes(buf[40..48].try_into().unwrap()),
		)
		.ok()?;
		Some(Self {
			version: u32::from_le_bytes(buf[8..12].try_into().unwrap()),
			partitions: u32::from_le_bytes(buf[12..16].try_into().unwrap()),
			segment_bytes: ByteSize::from_bytes(u64::from_le_bytes(buf[16..24].try_into().unwrap())),
			index_interval: ByteSize::from_bytes(u64::from_le_bytes(buf[24..32].try_into().unwrap())),
			segment_age,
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
