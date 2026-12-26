// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Write;

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	util::bounded_text::BoundedText,
	value::{TEXT_BYTES_MAX, Value},
};

pub(crate) fn concat(mut left: String, right: String, fragment: &Fragment) -> Result<Value, ValueError> {
	if left.len().checked_add(right.len()).is_none_or(|bytes| bytes > TEXT_BYTES_MAX) {
		return Err(too_large(fragment));
	}
	left.push_str(&right);
	Ok(Value::Utf8(left))
}

pub(crate) fn display(value: &Value, fragment: &Fragment) -> Result<String, ValueError> {
	BoundedText::write(|out| write!(out, "{value}")).ok_or_else(|| too_large(fragment))
}

fn too_large(fragment: &Fragment) -> ValueError {
	TypeError::TextTooLarge {
		max: TEXT_BYTES_MAX,
		fragment: fragment.clone(),
	}
	.into()
}
