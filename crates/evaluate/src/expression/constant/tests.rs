// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::constant::ConstantExpression;
use reifydb_value::{fragment::Fragment, value::column_view::ColumnView};

use super::constant_value;

#[test]
fn a_none_literal_is_a_none_column() {
	let none = ConstantExpression::None {
		fragment: Fragment::internal("none"),
	};

	let column = constant_value(&none, "none", 3).unwrap();
	let view = ColumnView::try_from(&column).unwrap();

	assert!(view.is_none(), "got {:?}", view.get_type());
	assert_eq!(view.len(), 3);
}
