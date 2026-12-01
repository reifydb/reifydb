// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::value::datetime::DateTime;

pub trait ClockNow {
	fn now(&self) -> DateTime;
}

pub trait RandomBytes {
	fn bytes_10(&self) -> [u8; 10];
}

#[cfg(test)]
pub(crate) mod tests;
