// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use crate::plan::logical::{AssignValue, LetValue};

impl<'bump> Display for LetValue<'bump> {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			LetValue::Expression(expr) => write!(f, "{}", expr),
			LetValue::Statement(plans) => write!(f, "Statement({} plans)", plans.len()),
			LetValue::EmptyFrame => write!(f, "EmptyFrame"),
		}
	}
}

impl<'bump> Display for AssignValue<'bump> {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			AssignValue::Expression(expr) => write!(f, "{}", expr),
			AssignValue::Statement(plans) => write!(f, "Statement({} plans)", plans.len()),
		}
	}
}
