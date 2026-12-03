// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

use reifydb_value::value::duration::Duration;

pub struct AtomicDurationMicros(AtomicU64);

impl AtomicDurationMicros {
	pub const fn zero() -> Self {
		Self(AtomicU64::new(0))
	}

	pub fn load(&self) -> Duration {
		Duration::from_micros_infallible(self.0.load(Ordering::Relaxed))
	}

	pub fn raise_to(&self, duration: Duration) {
		let micros = duration.microseconds().unwrap_or(0) as u64;
		let mut current = self.0.load(Ordering::Relaxed);
		while micros > current {
			match self.0.compare_exchange_weak(current, micros, Ordering::Relaxed, Ordering::Relaxed) {
				Ok(_) => break,
				Err(actual) => current = actual,
			}
		}
	}
}
