// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::context::clock::Instant;
use reifydb_value::value::duration::Duration;

#[derive(Debug, Clone)]
pub enum Schedule {
	FixedInterval(Duration),

	Once(Duration),
}

impl Schedule {
	pub fn next_execution(&self, after: Instant) -> Option<Instant> {
		match self {
			Schedule::FixedInterval(duration) => Some(after + duration.to_std()),
			Schedule::Once(_) => None,
		}
	}

	pub fn initial_delay(&self) -> Duration {
		match self {
			Schedule::FixedInterval(duration) => *duration,
			Schedule::Once(delay) => *delay,
		}
	}

	pub fn validate(&self) -> Result<(), String> {
		match self {
			Schedule::FixedInterval(duration) => {
				if duration.is_zero() {
					return Err("FixedInterval duration cannot be zero".to_string());
				}
				Ok(())
			}
			Schedule::Once(delay) => {
				if delay.is_zero() {
					return Err("Once delay cannot be zero".to_string());
				}
				Ok(())
			}
		}
	}
}

#[cfg(test)]
mod tests;
