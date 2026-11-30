// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn str(&self, key: &str) -> Result<Option<String>, ValueError> {
		self.opt(key, "a string")
	}

	pub fn require_str(&self, key: &str) -> Result<String, ValueError> {
		self.opt(key, "a string")?.ok_or_else(|| self.missing(key, "a string"))
	}

	pub fn str_or(&self, key: &str, default: &str) -> Result<String, ValueError> {
		Ok(self.opt::<String>(key, "a string")?.unwrap_or_else(|| default.to_string()))
	}
}

#[cfg(test)]
mod tests;
