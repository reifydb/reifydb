// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn i128(&self, key: &str) -> Result<Option<i128>, ValueError> {
		self.opt_coerce(key, "an integer")
	}

	pub fn require_i128(&self, key: &str) -> Result<i128, ValueError> {
		self.opt_coerce(key, "an integer")?.ok_or_else(|| self.missing(key, "an integer"))
	}

	pub fn i128_or(&self, key: &str, default: i128) -> Result<i128, ValueError> {
		Ok(self.opt_coerce(key, "an integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
