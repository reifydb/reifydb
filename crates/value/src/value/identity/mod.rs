// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt, ops::Deref, str::FromStr};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de, de::Visitor};
use uuid::Uuid;

use crate::{
	clock::{ClockNow, RandomBytes},
	value::uuid::Uuid7,
};

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Default)]
pub struct IdentityId(pub Uuid7);

impl IdentityId {
	pub fn generate<C: ClockNow, R: RandomBytes>(clock: &C, rng: &R) -> Self {
		IdentityId(Uuid7::generate(clock, rng))
	}

	pub fn new(id: Uuid7) -> Self {
		IdentityId(id)
	}

	pub fn value(&self) -> Uuid7 {
		self.0
	}

	pub fn anonymous() -> Self {
		let bytes = [
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x70, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		];
		IdentityId(Uuid7(Uuid::from_bytes(bytes)))
	}

	pub fn root() -> Self {
		let bytes = [
			0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F, 0xFF, 0xBF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
		];
		IdentityId(Uuid7(Uuid::from_bytes(bytes)))
	}

	pub fn system() -> Self {
		let bytes = [
			0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE, 0x7F, 0xFF, 0xBF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
		];
		IdentityId(Uuid7(Uuid::from_bytes(bytes)))
	}

	pub fn is_anonymous(&self) -> bool {
		*self == Self::anonymous()
	}

	pub fn is_root(&self) -> bool {
		*self == Self::root()
	}

	pub fn is_system(&self) -> bool {
		*self == Self::system()
	}

	pub fn sentinel_kind(&self) -> Option<IdentityKind> {
		if self.is_root() {
			Some(IdentityKind::Root)
		} else if self.is_system() {
			Some(IdentityKind::System)
		} else if self.is_anonymous() {
			Some(IdentityKind::Anonymous)
		} else {
			None
		}
	}

	pub fn is_privileged(&self) -> bool {
		matches!(self.sentinel_kind(), Some(IdentityKind::Root | IdentityKind::System))
	}
}

#[repr(u8)]
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum IdentityKind {
	User = 0,
	Service = 1,
	Root = 2,
	System = 3,
	Anonymous = 4,
	Guest = 5,
}

impl IdentityKind {
	pub fn to_u8(self) -> u8 {
		match self {
			IdentityKind::User => 0,
			IdentityKind::Service => 1,
			IdentityKind::Root => 2,
			IdentityKind::System => 3,
			IdentityKind::Anonymous => 4,
			IdentityKind::Guest => 5,
		}
	}

	pub fn from_u8(value: u8) -> Self {
		match value {
			0 => IdentityKind::User,
			1 => IdentityKind::Service,
			2 => IdentityKind::Root,
			3 => IdentityKind::System,
			4 => IdentityKind::Anonymous,
			5 => IdentityKind::Guest,
			_ => IdentityKind::User,
		}
	}

	pub fn as_str(self) -> &'static str {
		match self {
			IdentityKind::User => "user",
			IdentityKind::Service => "service",
			IdentityKind::Root => "root",
			IdentityKind::System => "system",
			IdentityKind::Anonymous => "anonymous",
			IdentityKind::Guest => "guest",
		}
	}

	pub fn is_builtin(self) -> bool {
		matches!(self, IdentityKind::Root | IdentityKind::System | IdentityKind::Anonymous)
	}
}

impl fmt::Display for IdentityKind {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(self.as_str())
	}
}

impl Deref for IdentityId {
	type Target = Uuid7;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<Uuid7> for IdentityId {
	fn eq(&self, other: &Uuid7) -> bool {
		self.0.eq(other)
	}
}

impl From<Uuid7> for IdentityId {
	fn from(id: Uuid7) -> Self {
		IdentityId(id)
	}
}

impl From<IdentityId> for Uuid7 {
	fn from(identity_id: IdentityId) -> Self {
		identity_id.0
	}
}

impl fmt::Display for IdentityId {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}", self.0)
	}
}

impl Serialize for IdentityId {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		Serialize::serialize(&self.0, serializer)
	}
}

impl<'de> Deserialize<'de> for IdentityId {
	fn deserialize<D>(deserializer: D) -> Result<IdentityId, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct Uuid7Visitor;

		impl<'de> Visitor<'de> for Uuid7Visitor {
			type Value = IdentityId;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("a UUID version 7")
			}

			fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				let uuid =
					Uuid::from_str(value).map_err(|e| E::custom(format!("invalid UUID: {}", e)))?;

				if uuid.get_version_num() != 7 {
					return Err(E::custom(format!(
						"expected UUID v7, got v{}",
						uuid.get_version_num()
					)));
				}

				Ok(IdentityId(Uuid7::from(uuid)))
			}

			fn visit_bytes<E>(self, value: &[u8]) -> Result<Self::Value, E>
			where
				E: de::Error,
			{
				let uuid = Uuid::from_slice(value)
					.map_err(|e| E::custom(format!("invalid UUID bytes: {}", e)))?;

				if uuid.get_version_num() != 7 {
					return Err(E::custom(format!(
						"expected UUID v7, got v{}",
						uuid.get_version_num()
					)));
				}

				Ok(IdentityId(Uuid7::from(uuid)))
			}
		}

		if deserializer.is_human_readable() {
			deserializer.deserialize_str(Uuid7Visitor)
		} else {
			deserializer.deserialize_bytes(Uuid7Visitor)
		}
	}
}

#[cfg(test)]
pub mod tests;
