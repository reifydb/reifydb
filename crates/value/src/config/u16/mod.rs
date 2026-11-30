// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn u16(&self, key: &str) -> Result<Option<u16>, ValueError> {
		self.opt_coerce(key, "an unsigned integer")
	}

	pub fn require_u16(&self, key: &str) -> Result<u16, ValueError> {
		self.opt_coerce(key, "an unsigned integer")?.ok_or_else(|| self.missing(key, "an unsigned integer"))
	}

	pub fn u16_or(&self, key: &str, default: u16) -> Result<u16, ValueError> {
		Ok(self.opt_coerce(key, "an unsigned integer")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
