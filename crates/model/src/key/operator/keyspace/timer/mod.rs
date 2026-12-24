// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{util::hash::xxh3_128, value::datetime::DateTime};

use crate::{
	key::typed::{
		BoundedKey, DenseKey, KeyLayout,
		direction::{Asc, Direction, KeyField, TailBytes},
		layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue, KeyValues},
	},
	metrics::heap::HeapSize,
	state::timer::TimerKind,
};

#[derive(Clone, Debug, PartialEq, Eq, Hash, KeyLayout, HeapSize)]
pub struct TimerWheelKey {
	pub due: Asc<DateTime>,
	pub kind: Asc<TimerKind>,
	pub key: Asc<TailBytes>,
}

pub fn timer_id(bytes: &[u8]) -> [u8; 16] {
	xxh3_128(bytes).0.to_be_bytes()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimerWheel;

#[cfg(test)]
mod tests;
