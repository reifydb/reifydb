// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::TypeError,
	value::{Value, value_type::TYPE_DEPTH_MAX},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NestingDepth(u16);

impl NestingDepth {
	pub const MAX: Self = Self(TYPE_DEPTH_MAX);

	pub const fn depth(self) -> u16 {
		self.0
	}

	pub fn check<'a>(values: impl IntoIterator<Item = &'a Value>) -> Result<(), TypeError> {
		match values.into_iter().all(|value| fits(value, Self::MAX.depth() - 1)) {
			true => Ok(()),
			false => Err(TypeError::MaxDepthExceeded),
		}
	}
}

fn fits(value: &Value, left: u16) -> bool {
	match value {
		Value::Any(inner) => fits(inner, left),
		Value::List(items, _) | Value::Tuple(items, _) => {
			left > 0 && items.iter().all(|item| fits(item, left - 1))
		}
		Value::Record(fields, _) => left > 0 && fields.iter().all(|(_, item)| fits(item, left - 1)),
		_ => true,
	}
}
