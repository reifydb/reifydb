// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

pub(crate) fn promote_pair(left: ValueType, right: ValueType) -> ValueType {
	match (left, right) {
		(ValueType::Any, other) => other,
		(other, ValueType::Any) => other,
		(left, right) => ValueType::promote(left, right),
	}
}

pub(crate) fn promote_all(types: impl IntoIterator<Item = ValueType>) -> ValueType {
	types.into_iter().reduce(promote_pair).unwrap_or(ValueType::Float64)
}

pub(crate) fn option_if_any_nullable(value_type: ValueType, args: &[TypeSpec]) -> TypeSpec {
	TypeSpec {
		value_type,
		optional: args.iter().any(|arg| arg.optional),
	}
}

pub(crate) fn promoted_return_type(args: &[TypeSpec]) -> TypeSpec {
	let promoted = promote_all(args.iter().map(|arg| arg.value_type.clone()));
	if promoted == ValueType::Any {
		return TypeSpec::optional(ValueType::Any);
	}
	option_if_any_nullable(promoted, args)
}

#[cfg(test)]
mod tests;
