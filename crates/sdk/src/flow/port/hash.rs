// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub const SEED: u64 = 0xcbf2_9ce4_8422_2325;
const PRIME: u64 = 0x0000_0100_0000_01b3;

pub const fn fnv(text: &str) -> u64 {
	fold(SEED, text.as_bytes())
}

pub const fn mix(hash: u64, value: u64) -> u64 {
	fold(hash, &value.to_le_bytes())
}

const fn fold(mut hash: u64, bytes: &[u8]) -> u64 {
	let mut position = 0;
	while position < bytes.len() {
		hash = (hash ^ bytes[position] as u64).wrapping_mul(PRIME);
		position += 1;
	}
	hash
}
