// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use reifydb_rql_expression::{Expression, constant::ConstantExpression};
use reifydb_rql_plan::{
	nodes,
	nodes::{InlineDataNode, inline::InlineRows},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::TypeConstraint};

use crate::{
	error::RqlError,
	plan::{
		logical,
		physical::{AppendPhysicalNode, AppendPhysicalSource, Compiler, PhysicalPlan},
	},
};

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

impl Compiler {
	#[inline(never)]
	pub(crate) fn compile_declare(
		&mut self,
		rx: &mut Transaction<'_>,
		declare_node: logical::control::DeclareNode,
	) -> Result<PhysicalPlan, ValueError> {
		let value = match declare_node.value {
			logical::LetValue::Expression(expr) => LetValue::Expression(expr),
			logical::LetValue::Statement(logical_plans) => match self.compile(rx, logical_plans)? {
				Some(plan) => LetValue::Statement(Box::new(plan)),
				None => LetValue::Expression(Expression::Constant(ConstantExpression::None {
					fragment: Fragment::internal("none"),
				})),
			},
			logical::LetValue::EmptyResultSet => LetValue::EmptyResultSet,
		};

		return Ok(PhysicalPlan::Declare(DeclareNode {
			name: declare_node.name.to_owned(),
			value,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_assign(
		&mut self,
		rx: &mut Transaction<'_>,
		assign_node: logical::control::AssignNode,
	) -> Result<PhysicalPlan, ValueError> {
		let value = match assign_node.value {
			logical::AssignValue::Expression(expr) => AssignValue::Expression(expr),
			logical::AssignValue::Statement(logical_plans) => match self.compile(rx, logical_plans)? {
				Some(plan) => AssignValue::Statement(Box::new(plan)),
				None => AssignValue::Expression(Expression::Constant(ConstantExpression::None {
					fragment: Fragment::internal("none"),
				})),
			},
		};

		return Ok(PhysicalPlan::Assign(AssignNode {
			name: assign_node.name.to_owned(),
			value,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_append(
		&mut self,
		rx: &mut Transaction<'_>,
		target: Fragment,
		source: logical::AppendSourcePlan,
	) -> Result<PhysicalPlan, ValueError> {
		let source = match source {
			logical::AppendSourcePlan::Statement(logical_plans) => {
				let Some(physical_plan) = self.compile(rx, logical_plans)? else {
					return Err(RqlError::MissingInput {
						operator: "append",
						fragment: Fragment::internal("append"),
					}
					.into());
				};
				AppendPhysicalSource::Statement(vec![physical_plan])
			}
			logical::AppendSourcePlan::Inline(inline) => AppendPhysicalSource::Inline(InlineDataNode {
				rows: InlineRows::Rows(inline.rows),
			}),
		};
		return Ok(PhysicalPlan::Append(AppendPhysicalNode {
			target: target.to_owned(),
			source,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_conditional(
		&mut self,
		rx: &mut Transaction<'_>,
		conditional_node: logical::control::ConditionalNode,
	) -> Result<PhysicalPlan, ValueError> {
		let then_branch = self.compile_branch(rx, conditional_node.then_branch)?;

		let mut else_ifs = Vec::new();
		for else_if in conditional_node.else_ifs {
			else_ifs.push(ElseIfBranch {
				condition: else_if.condition,
				then_branch: self.compile_branch(rx, else_if.then_branch)?,
			});
		}

		let else_branch = match conditional_node.else_branch {
			Some(statements) => Some(self.compile_branch(rx, statements)?),
			None => None,
		};

		return Ok(PhysicalPlan::Conditional(ConditionalNode {
			condition: conditional_node.condition,
			then_branch,
			else_ifs,
			else_branch,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_loop(
		&mut self,
		rx: &mut Transaction<'_>,
		loop_node: logical::control::LoopNode,
	) -> Result<PhysicalPlan, ValueError> {
		let mut body = Vec::new();
		for statement_plans in loop_node.body {
			if let Some(physical_plan) = self.compile(rx, statement_plans)? {
				body.push(physical_plan);
			}
		}
		return Ok(PhysicalPlan::Loop(LoopNode {
			body,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_while(
		&mut self,
		rx: &mut Transaction<'_>,
		while_node: logical::control::WhileNode,
	) -> Result<PhysicalPlan, ValueError> {
		let mut body = Vec::new();
		for statement_plans in while_node.body {
			if let Some(physical_plan) = self.compile(rx, statement_plans)? {
				body.push(physical_plan);
			}
		}
		return Ok(PhysicalPlan::While(WhileNode {
			condition: while_node.condition,
			body,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_for(
		&mut self,
		rx: &mut Transaction<'_>,
		for_node: logical::control::ForNode,
	) -> Result<PhysicalPlan, ValueError> {
		let Some(iterable) = self.compile(rx, for_node.iterable)? else {
			return Err(RqlError::MissingInput {
				operator: "for",
				fragment: Fragment::internal("for"),
			}
			.into());
		};
		let mut body = Vec::new();
		for statement_plans in for_node.body {
			if let Some(physical_plan) = self.compile(rx, statement_plans)? {
				body.push(physical_plan);
			}
		}
		return Ok(PhysicalPlan::For(ForNode {
			variable_name: for_node.variable_name.to_owned(),
			iterable: Box::new(iterable),
			body,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_define_function(
		&mut self,
		rx: &mut Transaction<'_>,
		def_node: logical::function::DefineFunctionNode,
	) -> Result<PhysicalPlan, ValueError> {
		let mut parameters = Vec::with_capacity(def_node.parameters.len());
		for p in def_node.parameters {
			parameters.push(nodes::FunctionParameter {
				name: p.name.to_owned(),
				type_constraint: p.type_constraint,
			});
		}

		let mut body = Vec::new();
		for statement_plans in def_node.body {
			if let Some(physical_plan) = self.compile(rx, statement_plans)? {
				body.push(physical_plan);
			}
		}

		return Ok(PhysicalPlan::DefineFunction(DefineFunctionNode {
			name: def_node.name.to_owned(),
			parameters,
			return_type: def_node.return_type,
			body,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_return(
		&mut self,
		rx: &mut Transaction<'_>,
		ret_node: logical::function::ReturnNode,
	) -> Result<PhysicalPlan, ValueError> {
		let value = match ret_node.value {
			Some(logical::function::ReturnValue::Expression(expr)) => Some(ReturnValue::Expression(expr)),
			Some(logical::function::ReturnValue::Statement(logical_plans)) => {
				match self.compile(rx, logical_plans)? {
					Some(plan) => Some(ReturnValue::Statement(Box::new(plan))),
					None => Some(ReturnValue::Expression(Expression::Constant(
						ConstantExpression::None {
							fragment: Fragment::internal("none"),
						},
					))),
				}
			}
			None => None,
		};

		return Ok(PhysicalPlan::Return(ReturnNode {
			value,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_call_function(
		&mut self,
		call_node: logical::function::CallFunctionNode,
	) -> Result<PhysicalPlan, ValueError> {
		return Ok(PhysicalPlan::CallFunction(CallFunctionNode {
			name: call_node.name.to_owned(),
			arguments: call_node.arguments,
			is_procedure_call: call_node.is_procedure_call,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_define_closure(
		&mut self,
		rx: &mut Transaction<'_>,
		closure_node: logical::control::DefineClosureNode,
	) -> Result<PhysicalPlan, ValueError> {
		let mut parameters = Vec::with_capacity(closure_node.parameters.len());
		for p in closure_node.parameters {
			parameters.push(nodes::FunctionParameter {
				name: p.name.to_owned(),
				type_constraint: p.type_constraint,
			});
		}

		let mut body = Vec::new();
		for statement_plans in closure_node.body {
			if let Some(physical_plan) = self.compile(rx, statement_plans)? {
				body.push(physical_plan);
			}
		}

		return Ok(PhysicalPlan::DefineClosure(DefineClosureNode {
			parameters,
			body,
		}));
	}
}
