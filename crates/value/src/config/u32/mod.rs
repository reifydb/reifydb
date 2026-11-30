// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u32(&self, key: &str) -> Result<Option<u32>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u32(&self, key: &str) -> Result<u32, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u32_or(&self, key: &str, default: u32) -> Result<u32, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
