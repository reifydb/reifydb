// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::Expression;
use reifydb_value::fragment::Fragment;

use crate::plan::logical::{AssignValue, ElseIfBranch, LetValue, LogicalPlan, function};

#[derive(Debug)]
pub struct DeclareNode<'bump> {
	pub name: Fragment,
	pub value: LetValue<'bump>,
}

#[derive(Debug)]
pub struct AssignNode<'bump> {
	pub name: Fragment,
	pub value: AssignValue<'bump>,
}

#[derive(Debug)]
pub struct ConditionalNode<'bump> {
	pub condition: Expression,
	pub then_branch: Vec<Vec<LogicalPlan<'bump>>>,
	pub else_ifs: Vec<ElseIfBranch<'bump>>,
	pub else_branch: Option<Vec<Vec<LogicalPlan<'bump>>>>,
}

#[derive(Debug)]
pub struct LoopNode<'bump> {
	pub body: Vec<Vec<LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct WhileNode<'bump> {
	pub condition: Expression,
	pub body: Vec<Vec<LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct ForNode<'bump> {
	pub variable_name: Fragment,
	pub iterable: Vec<LogicalPlan<'bump>>,
	pub body: Vec<Vec<LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct DefineClosureNode<'bump> {
	pub parameters: Vec<function::FunctionParameter>,
	pub body: Vec<Vec<LogicalPlan<'bump>>>,
}
