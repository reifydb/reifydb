// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::value::diff_type::DiffType;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChangeOp {
	Insert = 1,

	Update = 2,

	Remove = 3,

	Enter = 4,

	Leave = 5,
}

impl ChangeOp {
	#[inline]
	pub const fn as_u8(self) -> u8 {
		self as u8
	}

	#[inline]
	pub const fn from_u8(raw: u8) -> Option<Self> {
		match raw {
			1 => Some(ChangeOp::Insert),
			2 => Some(ChangeOp::Update),
			3 => Some(ChangeOp::Remove),
			4 => Some(ChangeOp::Enter),
			5 => Some(ChangeOp::Leave),
			_ => None,
		}
	}
}

impl From<DiffType> for ChangeOp {
	fn from(diff: DiffType) -> Self {
		match diff {
			DiffType::Insert => ChangeOp::Insert,
			DiffType::Update => ChangeOp::Update,
			DiffType::Remove => ChangeOp::Remove,
		}
	}
}
