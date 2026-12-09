// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::constant::ConstantExpression;
use reifydb_value::{fragment::Fragment, value::Value};

use super::constant_value;

#[test]
fn a_none_literal_is_a_none_column() {
	let none = ConstantExpression::None {
		fragment: Fragment::internal("none"),
	};

	let (value, field_type) = constant_value(&none).unwrap();

	assert!(matches!(value, Value::None { .. }), "got {:?}", field_type);
}
