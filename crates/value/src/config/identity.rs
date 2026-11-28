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
mod tests {
	use super::super::testutil::{config, rejected};
	use crate::value::{Value, identity::IdentityId};

	#[test]
	fn casts_identity_id_values() {
		let id = IdentityId::root();
		let cfg = config(vec![("id", Value::IdentityId(id))]);
		assert_eq!(cfg.identity_id("id").unwrap(), Some(id));
	}

	#[test]
	fn rejects_other_values() {
		let cfg = config(vec![("n", Value::Uint8(1)), ("s", Value::utf8("root"))]);
		assert_eq!(rejected(cfg.identity_id("n"), "n"), "CONV_006", "an integer is not an identity id");
		assert_eq!(rejected(cfg.identity_id("s"), "s"), "CONV_006", "a string is not an identity id");
	}

	#[test]
	fn or_and_require_behavior() {
		let id = IdentityId::root();
		let default = IdentityId::anonymous();
		let cfg = config(vec![("present", Value::IdentityId(id))]);
		assert_eq!(cfg.identity_id_or("present", default).unwrap(), id);
		assert_eq!(cfg.identity_id_or("absent", default).unwrap(), default);
		assert_eq!(cfg.require_identity_id("present").unwrap(), id);
	}

	#[test]
	fn require_errors_when_missing() {
		let cfg = config(vec![]);
		assert_eq!(rejected(cfg.require_identity_id("k"), "k"), "CONV_005");
	}
}
