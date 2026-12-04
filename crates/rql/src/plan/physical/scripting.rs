// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use reifydb_core::expression::{Expression, constant::ConstantExpression};
use reifydb_rql_frontend::bump::{BumpBox, BumpFragment};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::constraint::TypeConstraint};

use crate::{
	nodes,
	nodes::InlineDataNode,
	plan::{
		logical,
		physical::{AppendPhysicalNode, AppendPhysicalSource, Compiler, PhysicalPlan},
	},
};

#[derive(Debug)]
pub enum LetValue<'bump> {
	Expression(Expression),
	Statement(BumpBox<'bump, PhysicalPlan<'bump>>),
	EmptyFrame,
}

impl fmt::Display for LetValue<'_> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			LetValue::Expression(expr) => write!(f, "{}", expr),
			LetValue::Statement(plan) => write!(f, "Statement({:?})", plan),
			LetValue::EmptyFrame => write!(f, "EmptyFrame"),
		}
	}
}

#[derive(Debug)]
pub struct DeclareNode<'bump> {
	pub name: Fragment,
	pub value: LetValue<'bump>,
}

#[derive(Debug)]
pub enum AssignValue<'bump> {
	Expression(Expression),
	Statement(BumpBox<'bump, PhysicalPlan<'bump>>),
}

impl fmt::Display for AssignValue<'_> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			AssignValue::Expression(expr) => write!(f, "{}", expr),
			AssignValue::Statement(plan) => write!(f, "Statement({:?})", plan),
		}
	}
}

#[derive(Debug)]
pub struct AssignNode<'bump> {
	pub name: Fragment,
	pub value: AssignValue<'bump>,
}

#[derive(Debug)]
pub struct ConditionalNode<'bump> {
	pub condition: Expression,
	pub then_branch: Vec<PhysicalPlan<'bump>>,
	pub else_ifs: Vec<ElseIfBranch<'bump>>,
	pub else_branch: Option<Vec<PhysicalPlan<'bump>>>,
}

#[derive(Debug)]
pub struct ElseIfBranch<'bump> {
	pub condition: Expression,
	pub then_branch: Vec<PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct LoopNode<'bump> {
	pub body: Vec<PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct WhileNode<'bump> {
	pub condition: Expression,
	pub body: Vec<PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct ForNode<'bump> {
	pub variable_name: Fragment,
	pub iterable: BumpBox<'bump, PhysicalPlan<'bump>>,
	pub body: Vec<PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub struct DefineFunctionNode<'bump> {
	pub name: Fragment,
	pub parameters: Vec<nodes::FunctionParameter>,
	pub return_type: Option<TypeConstraint>,
	pub body: Vec<PhysicalPlan<'bump>>,
}

#[derive(Debug)]
pub enum ReturnValue<'bump> {
	Expression(Expression),
	Statement(BumpBox<'bump, PhysicalPlan<'bump>>),
}

impl fmt::Display for ReturnValue<'_> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			ReturnValue::Expression(expr) => write!(f, "{}", expr),
			ReturnValue::Statement(plan) => write!(f, "Statement({:?})", plan),
		}
	}
}

#[derive(Debug)]
pub struct ReturnNode<'bump> {
	pub value: Option<ReturnValue<'bump>>,
}

#[derive(Debug)]
pub struct CallFunctionNode {
	pub name: Fragment,
	pub arguments: Vec<Expression>,
	pub is_procedure_call: bool,
}

#[derive(Debug)]
pub struct DefineClosureNode<'bump> {
	pub parameters: Vec<nodes::FunctionParameter>,
	pub body: Vec<PhysicalPlan<'bump>>,
}

impl<'bump> Compiler<'bump> {
	#[inline(never)]
	pub(crate) fn compile_declare(
		&mut self,
		rx: &mut Transaction<'_>,
		declare_node: logical::control::DeclareNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let value = match declare_node.value {
			logical::LetValue::Expression(expr) => LetValue::Expression(expr),
			logical::LetValue::Statement(logical_plans) => match self.compile(rx, logical_plans)? {
				Some(plan) => LetValue::Statement(self.bump_box(plan)),
				None => LetValue::Expression(Expression::Constant(ConstantExpression::None {
					fragment: Fragment::internal("none"),
				})),
			},
			logical::LetValue::EmptyFrame => LetValue::EmptyFrame,
		};

		return Ok(PhysicalPlan::Declare(DeclareNode {
			name: self.interner.intern_fragment(&declare_node.name),
			value,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_assign(
		&mut self,
		rx: &mut Transaction<'_>,
		assign_node: logical::control::AssignNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let value = match assign_node.value {
			logical::AssignValue::Expression(expr) => AssignValue::Expression(expr),
			logical::AssignValue::Statement(logical_plans) => match self.compile(rx, logical_plans)? {
				Some(plan) => AssignValue::Statement(self.bump_box(plan)),
				None => AssignValue::Expression(Expression::Constant(ConstantExpression::None {
					fragment: Fragment::internal("none"),
				})),
			},
		};

		return Ok(PhysicalPlan::Assign(AssignNode {
			name: self.interner.intern_fragment(&assign_node.name),
			value,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_append(
		&mut self,
		rx: &mut Transaction<'_>,
		target: BumpFragment<'bump>,
		source: logical::AppendSourcePlan<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let source = match source {
			logical::AppendSourcePlan::Statement(logical_plans) => {
				let mut physical_plans = Vec::new();
				if let Some(physical_plan) = self.compile(rx, logical_plans)? {
					physical_plans.push(physical_plan);
				}
				AppendPhysicalSource::Statement(physical_plans)
			}
			logical::AppendSourcePlan::Inline(inline) => AppendPhysicalSource::Inline(InlineDataNode {
				rows: inline.rows,
			}),
		};
		return Ok(PhysicalPlan::Append(AppendPhysicalNode::IntoVariable {
			target: self.interner.intern_fragment(&target),
			source,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_conditional(
		&mut self,
		rx: &mut Transaction<'_>,
		conditional_node: logical::control::ConditionalNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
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
		loop_node: logical::control::LoopNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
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
		while_node: logical::control::WhileNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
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
		for_node: logical::control::ForNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let iterable = self.compile(rx, for_node.iterable)?.expect("For iterable must produce a plan");
		let mut body = Vec::new();
		for statement_plans in for_node.body {
			if let Some(physical_plan) = self.compile(rx, statement_plans)? {
				body.push(physical_plan);
			}
		}
		return Ok(PhysicalPlan::For(ForNode {
			variable_name: self.interner.intern_fragment(&for_node.variable_name),
			iterable: self.bump_box(iterable),
			body,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_define_function(
		&mut self,
		rx: &mut Transaction<'_>,
		def_node: logical::function::DefineFunctionNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let mut parameters = Vec::with_capacity(def_node.parameters.len());
		for p in def_node.parameters {
			parameters.push(nodes::FunctionParameter {
				name: self.interner.intern_fragment(&p.name),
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
			name: self.interner.intern_fragment(&def_node.name),
			parameters,
			return_type: def_node.return_type,
			body,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_return(
		&mut self,
		rx: &mut Transaction<'_>,
		ret_node: logical::function::ReturnNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let value = match ret_node.value {
			Some(logical::function::ReturnValue::Expression(expr)) => Some(ReturnValue::Expression(expr)),
			Some(logical::function::ReturnValue::Statement(logical_plans)) => {
				match self.compile(rx, logical_plans)? {
					Some(plan) => Some(ReturnValue::Statement(self.bump_box(plan))),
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
		call_node: logical::function::CallFunctionNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::CallFunction(CallFunctionNode {
			name: self.interner.intern_fragment(&call_node.name),
			arguments: call_node.arguments,
			is_procedure_call: call_node.is_procedure_call,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_define_closure(
		&mut self,
		rx: &mut Transaction<'_>,
		closure_node: logical::control::DefineClosureNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let mut parameters = Vec::with_capacity(closure_node.parameters.len());
		for p in closure_node.parameters {
			parameters.push(nodes::FunctionParameter {
				name: self.interner.intern_fragment(&p.name),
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
