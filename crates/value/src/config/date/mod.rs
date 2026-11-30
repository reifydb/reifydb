// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::date::Date};

impl ExtensionParams {
	pub fn date(&self, key: &str) -> Result<Option<Date>, ValueError> {
		self.opt_coerce(key, "a date")
	}

	pub fn require_date(&self, key: &str) -> Result<Date, ValueError> {
		self.opt_coerce(key, "a date")?.ok_or_else(|| self.missing(key, "a date"))
	}

	pub fn date_or(&self, key: &str, default: Date) -> Result<Date, ValueError> {
		Ok(self.opt_coerce(key, "a date")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
