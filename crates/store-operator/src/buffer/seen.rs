// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashSet,
	hash::{BuildHasherDefault, Hasher},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::util::hash::xxh3_64;

#[derive(Default)]
pub(crate) struct SeenHasher(u64);

impl Hasher for SeenHasher {
	fn finish(&self) -> u64 {
		self.0
	}

	fn write(&mut self, bytes: &[u8]) {
		for byte in bytes {
			self.0 = self.0.rotate_left(8) ^ u64::from(*byte);
		}
	}

	fn write_u64(&mut self, value: u64) {
		self.0 = value;
	}
}

pub(crate) type Seen = HashSet<u64, BuildHasherDefault<SeenHasher>>;

pub(crate) fn seen_hash(key: &EncodedKey) -> u64 {
	xxh3_64(key.as_slice()).0
}
