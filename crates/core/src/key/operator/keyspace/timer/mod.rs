// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::{util::hash::xxh3_128, value::datetime::DateTime};

use crate::{
	key::typed::{
		BoundedKey, DenseKey, KeyLayout,
		direction::{Asc, Direction, KeyBytes, KeyField},
		layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues},
	},
	metrics::heap::HeapSize,
	state::timer::TimerKind,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TimerWheelKey {
	pub due: Asc<DateTime>,
	pub kind: Asc<TimerKind>,
	pub key: Asc<KeyBytes>,
}

impl TimerWheelKey {
	const LEAD: u8 = 0x01;

	pub fn new(due: DateTime, kind: TimerKind, key: &EncodedKey) -> Self {
		let mut bytes = Vec::with_capacity(key.len() + 1);
		bytes.push(Self::LEAD);
		bytes.extend_from_slice(key.as_slice());
		Self {
			due: Asc(due),
			kind: Asc(kind),
			key: Asc(KeyBytes::new(bytes).expect("a timer key led by 0x01 never starts with 0xFF")),
		}
	}

	pub fn timer_key(&self) -> &[u8] {
		match self.key.0.as_bytes().split_first() {
			Some((&Self::LEAD, raw)) => raw,
			_ => panic!("timer wheel key {:?} does not lead with {:#04x}", self.key.0, Self::LEAD),
		}
	}
}

pub fn timer_id(bytes: &[u8]) -> [u8; 16] {
	xxh3_128(bytes).0.to_be_bytes()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerWheel;

#[cfg(test)]
mod tests;
