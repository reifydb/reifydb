// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::Expression;
use reifydb_value::fragment::Fragment;

use crate::plan::logical::{AssignValue, ElseIfBranch, LetValue, LogicalPlan, function};

#[derive(Debug)]
pub struct DeclareNode {
	pub name: Fragment,
	pub value: LetValue,
}

#[derive(Debug)]
pub struct AssignNode {
	pub name: Fragment,
	pub value: AssignValue,
}

#[derive(Debug)]
pub struct ConditionalNode {
	pub condition: Expression,
	pub then_branch: Vec<Vec<LogicalPlan>>,
	pub else_ifs: Vec<ElseIfBranch>,
	pub else_branch: Option<Vec<Vec<LogicalPlan>>>,
}

#[derive(Debug)]
pub struct LoopNode {
	pub body: Vec<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct WhileNode {
	pub condition: Expression,
	pub body: Vec<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct ForNode {
	pub variable_name: Fragment,
	pub iterable: Vec<LogicalPlan>,
	pub body: Vec<Vec<LogicalPlan>>,
}

#[derive(Debug)]
pub struct DefineClosureNode {
	pub parameters: Vec<function::FunctionParameter>,
	pub body: Vec<Vec<LogicalPlan>>,
}
