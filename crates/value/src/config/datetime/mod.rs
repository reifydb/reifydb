// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::datetime::DateTime};

impl ExtensionParams {
	pub fn datetime(&self, key: &str) -> Result<Option<DateTime>, ValueError> {
		self.opt_coerce(key, "a datetime")
	}

	pub fn require_datetime(&self, key: &str) -> Result<DateTime, ValueError> {
		self.opt_coerce(key, "a datetime")?.ok_or_else(|| self.missing(key, "a datetime"))
	}

	pub fn datetime_or(&self, key: &str, default: DateTime) -> Result<DateTime, ValueError> {
		Ok(self.opt_coerce(key, "a datetime")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
