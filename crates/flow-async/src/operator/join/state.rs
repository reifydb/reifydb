// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

use crate::operator::join::{published::PublishedLedger, store::Store};

pub(crate) struct JoinState {
	pub(crate) left: Store,
	pub(crate) right: Store,
	pub(crate) published: PublishedLedger,
}

impl JoinState {
	pub(crate) fn new(left: Vec<(String, ValueType)>, right: Vec<(String, ValueType)>) -> Self {
		Self {
			left: Store::new(JoinSide::Left, left),
			right: Store::new(JoinSide::Right, right),
			published: PublishedLedger::new(),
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
