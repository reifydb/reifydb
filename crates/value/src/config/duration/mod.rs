// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::duration::Duration};

impl ExtensionParams {
	pub fn duration(&self, key: &str) -> Result<Option<Duration>, ValueError> {
		self.opt(key, "a duration")
	}

	pub fn require_duration(&self, key: &str) -> Result<Duration, ValueError> {
		self.opt(key, "a duration")?.ok_or_else(|| self.missing(key, "a duration"))
	}

	pub fn duration_or(&self, key: &str, default: Duration) -> Result<Duration, ValueError> {
		Ok(self.opt(key, "a duration")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
