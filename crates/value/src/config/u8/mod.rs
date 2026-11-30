// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u8(&self, key: &str) -> Result<Option<u8>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u8(&self, key: &str) -> Result<u8, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u8_or(&self, key: &str, default: u8) -> Result<u8, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
