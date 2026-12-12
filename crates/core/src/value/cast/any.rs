// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{Value, value_type::ValueType},
};

use super::{cast_scalar, convert::Convert};

pub(crate) fn any_value_to(
	ctx: impl Convert + Copy,
	value: &Value,
	from: ValueType,
	target: ValueType,
	lazy_fragment: &impl LazyFragment,
) -> Result<Value, ValueError> {
	let inner = value.unwrap_any();
	if matches!(
		inner,
		Value::Any(_) | Value::Type(_) | Value::List(_, _) | Value::Record(_, _) | Value::Tuple(_, _)
	) {
		return Err(TypeError::UnsupportedCast {
			from,
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into());
	}
	cast_scalar(ctx, inner.clone(), target, lazy_fragment)
}
