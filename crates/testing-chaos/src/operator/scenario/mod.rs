// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rand::{RngExt, rngs::StdRng};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BatchSize {
	Constant(u32),

	Uniform {
		min: u32,
		max: u32,
	},

	Geometric {
		p: f64,
		max: u32,
	},
}

impl BatchSize {
	pub fn draw(&self, rng: &mut StdRng) -> u32 {
		match *self {
			BatchSize::Constant(n) => n.max(1),

			BatchSize::Uniform {
				min,
				max,
			} => {
				let min = min.max(1);
				rng.random_range(min..=max.max(min))
			}
			BatchSize::Geometric {
				p,
				max,
			} => {
				let max = max.max(1);
				let mut count = 1;
				while count < max && rng.random::<f64>() < p {
					count += 1;
				}
				count
			}
		}
	}
}

#[derive(Debug, Clone, Copy)]
pub struct SupportedOps {
	pub insert: bool,
	pub update: bool,
	pub remove: bool,
}

impl Default for SupportedOps {
	fn default() -> Self {
		Self::all()
	}
}

impl SupportedOps {
	pub const fn all() -> Self {
		Self {
			insert: true,
			update: true,
			remove: true,
		}
	}

	pub const fn insert_only() -> Self {
		Self {
			insert: true,
			update: false,
			remove: false,
		}
	}

	pub const fn no_remove() -> Self {
		Self {
			insert: true,
			update: true,
			remove: false,
		}
	}

	pub const fn no_update() -> Self {
		Self {
			insert: true,
			update: false,
			remove: true,
		}
	}

	pub const fn is_reachable(&self) -> bool {
		self.insert || !(self.update || self.remove)
	}
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Scenario {
	pub steps: u32,
	pub batch: BatchSize,
	pub remove_pct: u32,
	pub update_pct: u32,

	pub tick_pct: u32,

	pub coord_span_ms: u64,

	pub drain_at_ms: u64,

	pub live_max: Option<usize>,

	pub duplicate_update_burst: f64,

	pub update_as_remove_insert: f64,

	pub mixed_batches: bool,
}

impl Scenario {
	pub fn windowed(steps: u32, batch_max: u32, coord_span_ms: u64, drain_at_ms: u64) -> Self {
		Self {
			steps,
			batch: BatchSize::Uniform {
				min: 1,
				max: batch_max,
			},
			remove_pct: 0,
			update_pct: 0,
			tick_pct: 0,
			coord_span_ms,
			drain_at_ms,
			live_max: None,
			duplicate_update_burst: 0.0,
			update_as_remove_insert: 0.0,
			mixed_batches: false,
		}
	}

	pub fn mixed(steps: u32) -> Self {
		Self {
			steps,
			batch: BatchSize::Geometric {
				p: 0.4,
				max: 8,
			},
			remove_pct: 25,
			update_pct: 30,
			tick_pct: 0,
			coord_span_ms: 0,
			drain_at_ms: 0,
			live_max: Some(50),
			duplicate_update_burst: 0.3,
			update_as_remove_insert: 0.1,
			mixed_batches: true,
		}
	}

	pub fn with_batch(mut self, batch: BatchSize) -> Self {
		self.batch = batch;
		self
	}

	pub fn with_ops(mut self, ops: SupportedOps) -> Self {
		self.remove_pct = if ops.remove {
			25
		} else {
			0
		};
		self.update_pct = if ops.update {
			30
		} else {
			0
		};
		self
	}

	pub fn with_mix(mut self, remove_pct: u32, update_pct: u32, tick_pct: u32) -> Self {
		self.remove_pct = remove_pct;
		self.update_pct = update_pct;
		self.tick_pct = tick_pct;
		self
	}

	pub fn with_coord_span(mut self, coord_span_ms: u64) -> Self {
		self.coord_span_ms = coord_span_ms;
		self
	}

	pub fn with_live_max(mut self, live_max: usize) -> Self {
		self.live_max = Some(live_max);
		self
	}

	pub fn with_duplicate_update_burst(mut self, p: f64) -> Self {
		self.duplicate_update_burst = p;
		self
	}

	pub fn with_update_as_remove_insert(mut self, p: f64) -> Self {
		self.update_as_remove_insert = p;
		self
	}

	pub fn with_mixed_batches(mut self) -> Self {
		self.mixed_batches = true;
		self
	}

	pub(crate) fn rolls(p: f64) -> bool {
		p > 0.0
	}
}

#[cfg(test)]
mod tests;
