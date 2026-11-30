// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn usize(&self, key: &str) -> Result<Option<usize>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_usize(&self, key: &str) -> Result<usize, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn usize_or(&self, key: &str, default: usize) -> Result<usize, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
