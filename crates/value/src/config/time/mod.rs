// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::time::Time};

impl ExtensionParams {
	pub fn time(&self, key: &str) -> Result<Option<Time>, ValueError> {
		self.opt_coerce(key, "a time")
	}

	pub fn require_time(&self, key: &str) -> Result<Time, ValueError> {
		self.opt_coerce(key, "a time")?.ok_or_else(|| self.missing(key, "a time"))
	}

	pub fn time_or(&self, key: &str, default: Time) -> Result<Time, ValueError> {
		Ok(self.opt_coerce(key, "a time")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
