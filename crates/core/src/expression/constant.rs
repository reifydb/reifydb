// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
};

use reifydb_value::{
	fragment::Fragment,
	value::{constraint::Constraint, value_type::ValueType},
};
use serde::{Deserialize, Serialize};

use crate::{
	expression::Expression,
	interface::identifier::{ColumnIdentifier, ColumnObject},
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AccessObjectExpression {
	pub column: ColumnIdentifier,
}

impl AccessObjectExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		match &self.column.object {
			ColumnObject::Qualified {
				name,
				..
			} => Fragment::merge_all([name.clone(), self.column.name.clone()]),
			ColumnObject::Alias(alias) => Fragment::merge_all([alias.clone(), self.column.name.clone()]),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ConstantExpression {
	None {
		fragment: Fragment,
	},
	Bool {
		fragment: Fragment,
	},

	Number {
		fragment: Fragment,
	},

	Text {
		fragment: Fragment,
	},

	Temporal {
		fragment: Fragment,
	},

	Duration {
		fragment: Fragment,
	},
}

impl Display for ConstantExpression {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ConstantExpression::None {
				..
			} => write!(f, "none"),
			ConstantExpression::Bool {
				fragment,
			} => write!(f, "{}", fragment.text()),
			ConstantExpression::Number {
				fragment,
			} => write!(f, "{}", fragment.text()),
			ConstantExpression::Text {
				fragment,
			} => write!(f, "\"{}\"", fragment.text()),
			ConstantExpression::Temporal {
				fragment,
			} => write!(f, "{}", fragment.text()),
			ConstantExpression::Duration {
				fragment,
			} => write!(f, "{}", fragment.text()),
		}
	}
}

impl ConstantExpression {
	pub fn infer_type(&self) -> ValueType {
		match self {
			ConstantExpression::None {
				..
			} => ValueType::Any,
			ConstantExpression::Bool {
				..
			} => ValueType::Bool,
			ConstantExpression::Number {
				..
			} => ValueType::Int32,
			ConstantExpression::Text {
				..
			} => ValueType::Utf8,
			ConstantExpression::Temporal {
				..
			} => ValueType::DateTime,
			ConstantExpression::Duration {
				..
			} => ValueType::Duration,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CastExpression {
	pub fragment: Fragment,
	pub expression: Box<Expression>,
	pub to: TypeExpression,
}

impl CastExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		Fragment::merge_all([
			self.fragment.clone(),
			self.expression.full_fragment_owned(),
			self.to.full_fragment_owned(),
		])
	}

	pub fn lazy_fragment(&self) -> impl Fn() -> Fragment {
		move || self.full_fragment_owned()
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TypeExpression {
	pub fragment: Fragment,
	pub ty: ValueType,
	pub optional: bool,
	pub constraint: Option<Constraint>,
}

impl TypeExpression {
	pub fn full_fragment_owned(&self) -> Fragment {
		self.fragment.clone()
	}

	pub fn lazy_fragment(&self) -> impl Fn() -> Fragment {
		move || self.full_fragment_owned()
	}
}
