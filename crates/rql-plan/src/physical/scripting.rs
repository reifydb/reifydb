// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use reifydb_rql_expression::Expression;
use reifydb_value::{fragment::Fragment, value::constraint::TypeConstraint};

use crate::{nodes, physical::PhysicalPlan};

#[derive(Debug)]
pub enum LetValue {
	Expression(Expression),
	Statement(Box<PhysicalPlan>),
	EmptyResultSet,
}

impl fmt::Display for LetValue {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			LetValue::Expression(expr) => write!(f, "{}", expr),
			LetValue::Statement(plan) => write!(f, "Statement({:?})", plan),
			LetValue::EmptyResultSet => write!(f, "EmptyResultSet"),
		}
	}
}

#[derive(Debug)]
pub struct DeclareNode {
	pub name: Fragment,
	pub value: LetValue,
}

#[derive(Debug)]
pub enum AssignValue {
	Expression(Expression),
	Statement(Box<PhysicalPlan>),
}

impl fmt::Display for AssignValue {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			AssignValue::Expression(expr) => write!(f, "{}", expr),
			AssignValue::Statement(plan) => write!(f, "Statement({:?})", plan),
		}
	}
}

#[derive(Debug)]
pub struct AssignNode {
	pub name: Fragment,
	pub value: AssignValue,
}

#[derive(Debug)]
pub struct ConditionalNode {
	pub condition: Expression,
	pub then_branch: Vec<PhysicalPlan>,
	pub else_ifs: Vec<ElseIfBranch>,
	pub else_branch: Option<Vec<PhysicalPlan>>,
}

#[derive(Debug)]
pub struct ElseIfBranch {
	pub condition: Expression,
	pub then_branch: Vec<PhysicalPlan>,
}

#[derive(Debug)]
pub struct LoopNode {
	pub body: Vec<PhysicalPlan>,
}

#[derive(Debug)]
pub struct WhileNode {
	pub condition: Expression,
	pub body: Vec<PhysicalPlan>,
}

#[derive(Debug)]
pub struct ForNode {
	pub variable_name: Fragment,
	pub iterable: Box<PhysicalPlan>,
	pub body: Vec<PhysicalPlan>,
}

#[derive(Debug)]
pub struct DefineFunctionNode {
	pub name: Fragment,
	pub parameters: Vec<nodes::FunctionParameter>,
	pub return_type: Option<TypeConstraint>,
	pub body: Vec<PhysicalPlan>,
}

#[derive(Debug)]
pub enum ReturnValue {
	Expression(Expression),
	Statement(Box<PhysicalPlan>),
}

impl fmt::Display for ReturnValue {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			ReturnValue::Expression(expr) => write!(f, "{}", expr),
			ReturnValue::Statement(plan) => write!(f, "Statement({:?})", plan),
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

#[derive(Debug)]
pub struct DefineClosureNode {
	pub parameters: Vec<nodes::FunctionParameter>,
	pub body: Vec<PhysicalPlan>,
}
