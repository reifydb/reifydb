// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u64(&self, key: &str) -> Result<Option<u64>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u64(&self, key: &str) -> Result<u64, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u64_or(&self, key: &str, default: u64) -> Result<u64, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
