// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

#[cfg(any(reifydb_target = "host", reifydb_dst))]
mod host;
#[cfg(reifydb_target = "wasi")]
mod wasi;
#[cfg(reifydb_target = "wasm")]
mod wasm;

#[cfg(any(reifydb_target = "host", reifydb_dst))]
pub use host::{Clock, Instant, MockClock};
use reifydb_value::{clock::ClockNow, value::datetime::DateTime};
#[cfg(reifydb_target = "wasi")]
pub use wasi::{Clock, Instant, MockClock};
#[cfg(reifydb_target = "wasm")]
pub use wasm::{Clock, Instant, MockClock};

impl ClockNow for Clock {
	fn now(&self) -> DateTime {
		Clock::now(self)
	}
}

pub trait TimerWake: Debug + Send + Sync {
	fn wake(&self);

	fn is_cancelled(&self) -> bool;
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct TimerId(u64);

#[cfg(test)]
mod tests;
