// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::error::ValueError;

impl ExtensionParams {
	pub fn f64(&self, key: &str) -> Result<Option<f64>, ValueError> {
		self.opt_coerce(key, "a number")
	}

	pub fn require_f64(&self, key: &str) -> Result<f64, ValueError> {
		self.opt_coerce(key, "a number")?.ok_or_else(|| self.missing(key, "a number"))
	}

	pub fn f64_or(&self, key: &str, default: f64) -> Result<f64, ValueError> {
		Ok(self.opt_coerce(key, "a number")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
