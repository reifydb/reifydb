// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn bool(&self, key: &str) -> Result<Option<bool>, ValueError> {
		self.opt(key, "a boolean")
	}

	pub fn require_bool(&self, key: &str) -> Result<bool, ValueError> {
		self.opt(key, "a boolean")?.ok_or_else(|| self.missing(key, "a boolean"))
	}

	pub fn bool_or(&self, key: &str, default: bool) -> Result<bool, ValueError> {
		Ok(self.opt(key, "a boolean")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
