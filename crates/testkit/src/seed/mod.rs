// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::hash_map::{DefaultHasher, RandomState},
	env,
	hash::{BuildHasher, Hash, Hasher},
	sync::LazyLock,
};

const SCHEDULE_SALT: u64 = 0x5343_4845_4455_4c45;
const GOLDEN: u64 = 0x9e37_79b9_7f4a_7c15;

static PROCESS_BASE: LazyLock<u64> = LazyLock::new(|| RandomState::new().build_hasher().finish());

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seeds {
	pub workload: u64,
	pub schedule: u64,
}

pub fn resolve(name: &str, index: u64) -> Seeds {
	resolve_from(pinned("SEED"), *PROCESS_BASE, name, index)
}

pub fn derive(base: u64, salt: u64) -> u64 {
	mix(base ^ mix(salt))
}

#[derive(Clone, Debug)]
pub struct Stream {
	state: u64,
}

impl Stream {
	pub fn new(seed: u64, salt: u64) -> Self {
		Self {
			state: derive(seed, salt),
		}
	}

	pub fn next_u64(&mut self) -> u64 {
		self.state = self.state.wrapping_add(GOLDEN);
		finish(self.state)
	}

	pub fn below(&mut self, bound: u64) -> u64 {
		assert!(bound > 0, "a stream cannot draw below zero");
		self.next_u64() % bound
	}

	pub fn chance(&mut self, hits: u64, out_of: u64) -> bool {
		self.below(out_of) < hits
	}

	pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
		assert!(!items.is_empty(), "a stream cannot pick from an empty list");
		&items[self.below(items.len() as u64) as usize]
	}
}

fn mix(value: u64) -> u64 {
	finish(value.wrapping_add(GOLDEN))
}

fn finish(value: u64) -> u64 {
	let value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
	let value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
	value ^ (value >> 31)
}

fn resolve_from(workload: Option<u64>, base: u64, name: &str, index: u64) -> Seeds {
	match workload {
		Some(workload) => Seeds {
			workload,
			schedule: derive(workload, SCHEDULE_SALT ^ index),
		},
		None => {
			let workload = derive(named(base, name), index);
			Seeds {
				workload,
				schedule: derive(workload, SCHEDULE_SALT),
			}
		}
	}
}

fn named(base: u64, name: &str) -> u64 {
	let mut hasher = DefaultHasher::new();
	base.hash(&mut hasher);
	name.hash(&mut hasher);
	hasher.finish()
}

fn pinned(variable: &str) -> Option<u64> {
	let raw = env::var(variable).ok()?;
	Some(raw.trim().parse::<u64>().unwrap_or_else(|error| panic!("{variable} must be a u64, got '{raw}': {error}")))
}

#[cfg(test)]
mod tests;
