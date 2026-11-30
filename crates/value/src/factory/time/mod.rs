// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::{datetime::DateTime, duration::Duration};

pub fn millis(value: u64) -> Duration {
	Duration::from_milliseconds_const(value as i64)
}

pub fn secs(value: u64) -> Duration {
	Duration::from_seconds_const(value as i64)
}

pub fn at_millis(value: i64) -> DateTime {
	DateTime::from_millis(value)
}

pub fn at_nanos(value: i64) -> DateTime {
	DateTime::from_nanos(value)
}

#[cfg(test)]
mod tests;
