// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn i64(&self, key: &str) -> Result<Option<i64>, ValueError> {
		self.opt_coerce(key, "an integer")
	}

	pub fn require_i64(&self, key: &str) -> Result<i64, ValueError> {
		self.opt_coerce(key, "an integer")?.ok_or_else(|| self.missing(key, "an integer"))
	}

	pub fn i64_or(&self, key: &str, default: i64) -> Result<i64, ValueError> {
		Ok(self.opt_coerce(key, "an integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
