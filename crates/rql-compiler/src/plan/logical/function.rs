// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::{self, Display, Formatter};

use reifydb_rql_expression::Expression;
use reifydb_value::{fragment::Fragment, value::constraint::TypeConstraint};

use super::LogicalPlan;

#[derive(Debug, Clone)]
pub struct FunctionParameter {
	pub name: Fragment,

	pub type_constraint: Option<TypeConstraint>,
}

#[derive(Debug)]
pub struct DefineFunctionNode {
	pub name: Fragment,

	pub parameters: Vec<FunctionParameter>,

	pub return_type: Option<TypeConstraint>,

	pub body: Vec<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub enum ReturnValue {
	Expression(Expression),
	Statement(Vec<LogicalPlan>),
}

impl Display for ReturnValue {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			ReturnValue::Expression(expr) => write!(f, "{}", expr),
			ReturnValue::Statement(plans) => write!(f, "Statement({} plans)", plans.len()),
		}
	}
}

#[derive(Debug)]
pub struct ReturnNode {
	pub value: Option<ReturnValue>,
}

#[derive(Debug)]
pub struct CallFunctionNode {
	pub name: Fragment,

	pub arguments: Vec<Expression>,

	pub is_procedure_call: bool,
}
