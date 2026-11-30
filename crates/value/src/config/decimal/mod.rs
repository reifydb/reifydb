// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::decimal::Decimal};

impl ExtensionParams {
	pub fn decimal(&self, key: &str) -> Result<Option<Decimal>, ValueError> {
		self.opt(key, "a decimal")
	}

	pub fn require_decimal(&self, key: &str) -> Result<Decimal, ValueError> {
		self.opt(key, "a decimal")?.ok_or_else(|| self.missing(key, "a decimal"))
	}

	pub fn decimal_or(&self, key: &str, default: Decimal) -> Result<Decimal, ValueError> {
		Ok(self.opt(key, "a decimal")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
