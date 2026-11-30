// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn f32(&self, key: &str) -> Result<Option<f32>, ValueError> {
		self.opt_coerce(key, "a number")
	}

	pub fn require_f32(&self, key: &str) -> Result<f32, ValueError> {
		self.opt_coerce(key, "a number")?.ok_or_else(|| self.missing(key, "a number"))
	}

	pub fn f32_or(&self, key: &str, default: f32) -> Result<f32, ValueError> {
		Ok(self.opt_coerce(key, "a number")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
