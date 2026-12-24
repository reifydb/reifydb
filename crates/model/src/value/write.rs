// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::ValueError,
	fragment::LazyFragment,
	value::value_type::{ValueType, type_spec::TypeSpec},
};

use crate::error::CoreError;

pub fn check_digest_write_type(
	actual: &ValueType,
	target: &TypeSpec,
	fragment: impl LazyFragment,
) -> Result<(), ValueError> {
	let involves_digest =
		matches!(actual, ValueType::Digest { .. }) || matches!(target.value_type, ValueType::Digest { .. });
	if !involves_digest || *actual == target.value_type {
		return Ok(());
	}
	Err(CoreError::DigestWriteTypeMismatch {
		fragment: fragment.fragment(),
		expected: target.clone(),
		actual: actual.clone(),
	}
	.into())
}
