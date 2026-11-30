// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::ExtensionParams;
use crate::{error::ValueError, value::identity::IdentityId};

impl ExtensionParams {
	pub fn identity_id(&self, key: &str) -> Result<Option<IdentityId>, ValueError> {
		self.opt(key, "an identity id")
	}

	pub fn require_identity_id(&self, key: &str) -> Result<IdentityId, ValueError> {
		self.opt(key, "an identity id")?.ok_or_else(|| self.missing(key, "an identity id"))
	}

	pub fn identity_id_or(&self, key: &str, default: IdentityId) -> Result<IdentityId, ValueError> {
		Ok(self.opt(key, "an identity id")?.unwrap_or(default))
	}
}

#[cfg(test)]
mod tests;
