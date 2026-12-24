// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
pub enum Durability {
	Persistent,
	Volatile,
}

impl Durability {
	pub const fn to_u8(self) -> u8 {
		match self {
			Durability::Persistent => 0,
			Durability::Volatile => 1,
		}
	}

	pub const fn from_u8(value: u8) -> Option<Self> {
		match value {
			0 => Some(Durability::Persistent),
			1 => Some(Durability::Volatile),
			_ => None,
		}
	}

	pub const fn as_str(&self) -> &'static str {
		match self {
			Durability::Persistent => "persistent",
			Durability::Volatile => "volatile",
		}
	}
}
