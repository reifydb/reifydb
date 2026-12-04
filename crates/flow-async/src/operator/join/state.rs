// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::operator::join::store::Store;

pub(crate) struct JoinState {
	pub(crate) left: Store,
	pub(crate) right: Store,
}

impl JoinState {
	pub(crate) fn new() -> Self {
		Self {
			left: Store::new(JoinSide::Left),
			right: Store::new(JoinSide::Right),
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinSide {
	Left,
	Right,
}

impl JoinSide {
	pub(crate) fn tag(&self) -> u8 {
		match self {
			JoinSide::Left => 0,
			JoinSide::Right => 1,
		}
	}

	pub(crate) fn from_tag(tag: u8) -> Option<Self> {
		match tag {
			0 => Some(JoinSide::Left),
			1 => Some(JoinSide::Right),
			_ => None,
		}
	}
}
