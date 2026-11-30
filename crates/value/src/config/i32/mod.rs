// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn i32(&self, key: &str) -> Result<Option<i32>, ValueError> {
		self.opt_coerce(key, "an integer")
	}

	pub fn require_i32(&self, key: &str) -> Result<i32, ValueError> {
		self.opt_coerce(key, "an integer")?.ok_or_else(|| self.missing(key, "an integer"))
	}

	pub fn i32_or(&self, key: &str, default: i32) -> Result<i32, ValueError> {
		Ok(self.opt_coerce(key, "an integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
