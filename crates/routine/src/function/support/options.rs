// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

pub(crate) fn optional_return_type(value_type: ValueType, args: &[TypeSpec]) -> TypeSpec {
	TypeSpec {
		value_type,
		optional: args.iter().any(|arg| arg.optional),
	}
}
