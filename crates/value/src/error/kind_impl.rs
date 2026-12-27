// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use crate::error::{BinaryOp, ColumnReadReason, LogicalOp, OperandCategory, UnaryOp};

impl Display for UnaryOp {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			UnaryOp::Not => f.write_str("NOT"),
		}
	}
}

impl BinaryOp {
	pub fn symbol(&self) -> &'static str {
		match self {
			BinaryOp::Add => "+",
			BinaryOp::Sub => "-",
			BinaryOp::Mul => "*",
			BinaryOp::Div => "/",
			BinaryOp::Rem => "%",
			BinaryOp::Equal => "==",
			BinaryOp::NotEqual => "!=",
			BinaryOp::LessThan => "<",
			BinaryOp::LessThanEqual => "<=",
			BinaryOp::GreaterThan => ">",
			BinaryOp::GreaterThanEqual => ">=",
			BinaryOp::Between => "BETWEEN",
		}
	}
}

impl Display for BinaryOp {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(self.symbol())
	}
}

impl Display for LogicalOp {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			LogicalOp::Not => f.write_str("NOT"),
			LogicalOp::And => f.write_str("AND"),
			LogicalOp::Or => f.write_str("OR"),
			LogicalOp::Xor => f.write_str("XOR"),
		}
	}
}

impl Display for OperandCategory {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			OperandCategory::Number => f.write_str("number"),
			OperandCategory::Text => f.write_str("text"),
			OperandCategory::Temporal => f.write_str("temporal value"),
			OperandCategory::Uuid => f.write_str("UUID"),
			OperandCategory::Other(value_type) => write!(f, "{value_type}"),
		}
	}
}

impl Display for ColumnReadReason {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ColumnReadReason::WrongType => f.write_str("wrong type"),
			ColumnReadReason::DoesNotFit => f.write_str("does not fit"),
		}
	}
}
