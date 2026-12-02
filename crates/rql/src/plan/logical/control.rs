// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::collections::Vec as BumpVec;
use reifydb_core::expression::Expression;
use reifydb_rql_frontend::bump::BumpFragment;

use crate::plan::logical::{AssignValue, ElseIfBranch, LetValue, LogicalPlan, function};

#[derive(Debug)]
pub struct DeclareNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub value: LetValue<'bump>,
}

#[derive(Debug)]
pub struct AssignNode<'bump> {
	pub name: BumpFragment<'bump>,
	pub value: AssignValue<'bump>,
}

#[derive(Debug)]
pub struct ConditionalNode<'bump> {
	pub condition: Expression,
	pub then_branch: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
	pub else_ifs: Vec<ElseIfBranch<'bump>>,
	pub else_branch: Option<Vec<BumpVec<'bump, LogicalPlan<'bump>>>>,
}

#[derive(Debug)]
pub struct LoopNode<'bump> {
	pub body: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct WhileNode<'bump> {
	pub condition: Expression,
	pub body: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct ForNode<'bump> {
	pub variable_name: BumpFragment<'bump>,
	pub iterable: BumpVec<'bump, LogicalPlan<'bump>>,
	pub body: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct DefineClosureNode<'bump> {
	pub parameters: Vec<function::FunctionParameter<'bump>>,
	pub body: Vec<BumpVec<'bump, LogicalPlan<'bump>>>,
}
