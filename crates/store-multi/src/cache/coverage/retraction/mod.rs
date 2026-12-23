// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct Retractions(AtomicU64);

impl Retractions {
	pub fn new() -> Self {
		Self(AtomicU64::new(0))
	}

	pub fn token(&self) -> u64 {
		self.0.load(Ordering::SeqCst)
	}

	pub fn record(&self) {
		self.0.fetch_add(1, Ordering::SeqCst);
	}

	pub fn unchanged(&self, token: u64) -> bool {
		self.token() == token
	}
}

#[cfg(test)]
mod tests;
