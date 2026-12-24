// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::Ordering;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::interface::catalog::flow::OperatorId;
use reifydb_runtime::sync::atomic::{AtomicU8, AtomicU64};
use reifydb_value::{byte_size::ByteSize, util::hash::xxh3_128};

const ROWS: usize = 4;
const BYTES_PER_COLUMN: u64 = 2048;
const AGE_EVERY_WIDTHS: u64 = 8;
const OPERATOR_MIX: u128 = 0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835;

pub(crate) struct ReadGate {
	counters: Box<[AtomicU8]>,
	pub(crate) width: usize,
	admit_reads: u8,
	reads: AtomicU64,
	age_every: u64,
}

impl ReadGate {
	pub(crate) fn new(budget: ByteSize, admit_reads: u8) -> Self {
		let width = budget.as_bytes().div_ceil(BYTES_PER_COLUMN).max(1).next_power_of_two() as usize;
		Self {
			counters: (0..width * ROWS).map(|_| AtomicU8::new(0)).collect(),
			width,
			admit_reads: admit_reads.max(1),
			reads: AtomicU64::new(0),
			age_every: width as u64 * AGE_EVERY_WIDTHS,
		}
	}

	pub(crate) fn note_read(&self, operator: OperatorId, key: &EncodedKey) -> bool {
		let mixed = xxh3_128(key.as_ref()).0 ^ u128::from(operator.0).wrapping_mul(OPERATOR_MIX);
		let mask = self.width - 1;
		let estimate = (0..ROWS)
			.map(|row| {
				let column = (mixed >> (32 * row)) as usize & mask;
				let counter = &self.counters[row * self.width + column];
				let mut count = counter.load(Ordering::Relaxed);
				while count < self.admit_reads {
					match counter.compare_exchange_weak(
						count,
						count + 1,
						Ordering::Relaxed,
						Ordering::Relaxed,
					) {
						Ok(_) => return count + 1,
						Err(now) => count = now,
					}
				}
				count
			})
			.min()
			.unwrap_or(0);
		if (self.reads.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(self.age_every) {
			self.age();
		}
		estimate >= self.admit_reads
	}

	fn age(&self) {
		for counter in self.counters.iter() {
			counter.store(counter.load(Ordering::Relaxed) >> 1, Ordering::Relaxed);
		}
	}
}
