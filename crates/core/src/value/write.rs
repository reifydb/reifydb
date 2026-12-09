// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::ValueError, fragment::LazyFragment, value::value_type::ValueType};

use crate::error::CoreError;

pub fn check_digest_write_type(
	actual: &ValueType,
	target: &ValueType,
	fragment: impl LazyFragment,
) -> Result<(), ValueError> {
	let expected = target.inner_type();
	let involves_digest =
		matches!(actual, ValueType::Digest { .. }) || matches!(expected, ValueType::Digest { .. });
	if !involves_digest || actual == expected {
		return Ok(());
	}
	Err(CoreError::DigestWriteTypeMismatch {
		fragment: fragment.fragment(),
		expected: target.clone(),
		actual: actual.clone(),
	}
	.into())
}
