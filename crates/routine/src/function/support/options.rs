// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

pub(crate) fn optional_return_type(value_type: ValueType, args: &[(ValueType, bool)]) -> ValueType {
	if args.iter().any(|(_, nullable)| *nullable) && !value_type.is_option() {
		ValueType::Option(Box::new(value_type))
	} else {
		value_type
	}
}
