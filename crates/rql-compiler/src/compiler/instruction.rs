// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, sync::Arc};

use reifydb_routine_abi::registry::Routines;
use reifydb_rql_expression::{AliasExpression, Expression, reference::IdentExpression};
use reifydb_rql_plan::{
	instruction::{Addr, Instruction},
	nodes,
	query::QueryPlan,
};
use reifydb_rql_syntax::token::{keyword::Keyword, operator::Operator, tokenize};
use reifydb_value::{error::ValueError, fragment::Fragment, value::Value};

use crate::{
	compiler::{
		InstructionCompiler, OUTPUT_COLUMN,
		visit::{Folding, PlanVisitor, visit_instruction},
	},
	plan::physical::PhysicalPlan,
};

pub(crate) fn compile_instructions(plan: PhysicalPlan, routines: &Routines) -> Result<Arc<[Instruction]>, ValueError> {
	let mut compiler = InstructionCompiler::new(routines.clone());
	compiler.compile_plan(plan)?;
	compiler.emit(Instruction::Halt);
	Ok(compiler.instructions.into())
}

#[derive(Default)]
struct Reads {
	names: Vec<Fragment>,
	calls: Vec<Fragment>,
}

impl PlanVisitor for Reads {
	fn expression(&mut self, expression: &mut Expression, _folding: Folding) {
		expression.visit(|node| match node {
			Expression::Variable(variable) => self.names.push(variable.fragment.clone()),
			Expression::Column(column) => self.names.push(column.0.name.clone()),
			Expression::Call(call) => {
				self.names.push(call.func.0.clone());
				self.calls.push(call.func.0.clone());
			}
			_ => {}
		});
	}

	fn source(&mut self, plan: &mut QueryPlan) -> Result<(), ValueError> {
		match plan {
			QueryPlan::PendingAccess(node) => node
				.conditions
				.iter_mut()
				.for_each(|condition| self.expression(condition, Folding::Never)),
			QueryPlan::InlineData(node) => {
				for field in node.rows.rows_mut().iter_mut().flatten() {
					self.expression(&mut field.expression, Folding::Never);
				}
			}
			QueryPlan::RemoteScan(node) => node.variables.iter().for_each(|name| self.variable(name)),
			other => unreachable!("{} is not a source with literals", other.name()),
		}
		Ok(())
	}

	fn literal_push(&mut self, _instruction: &mut Instruction) -> Result<(), ValueError> {
		Ok(())
	}

	fn variable(&mut self, name: &str) {
		self.names.push(Fragment::internal(name));
	}
}

fn bare(name: &Fragment) -> &str {
	name.text().strip_prefix('$').unwrap_or(name.text())
}

fn names_in(rql: &str) -> Result<Vec<Fragment>, ValueError> {
	let tokens = tokenize(Arc::from(rql))?;
	Ok(tokens
		.as_slice()
		.iter()
		.filter(|token| token.is_variable() || token.is_identifier())
		.map(|token| tokens.fragment(token))
		.collect())
}

pub(crate) fn scan_free_variables(
	body: &mut [Instruction],
	params: &[nodes::FunctionParameter],
) -> Result<Vec<Fragment>, ValueError> {
	let mut reads = Reads::default();
	for instruction in body {
		match instruction {
			Instruction::LoadVar(name) | Instruction::StoreVar(name) => reads.names.push(name.clone()),
			Instruction::Append {
				target,
			} => reads.names.push(target.clone()),
			Instruction::Call {
				name,
				type_arguments,
				..
			} => {
				reads.names.push(name.clone());
				reads.names.extend(type_arguments.iter().map(|(_, name)| name.clone()));
			}
			Instruction::AssertBlock(node) => reads.names.extend(names_in(&node.rql)?),
			Instruction::FieldAccess {
				object,
				..
			} => reads.names.push(object.clone()),
			Instruction::DefineClosure(closure) => reads.names.extend(closure.captures.iter().cloned()),
			Instruction::DefineFunction(_) => {}
			other => visit_instruction(other, &mut reads)?,
		}
	}
	let mut seen: HashSet<String> = params.iter().map(|param| bare(&param.name).to_string()).collect();
	Ok(reads.names.into_iter().filter(|name| seen.insert(bare(name).to_string())).collect())
}

fn calls_in(rql: &str) -> Result<Vec<Fragment>, ValueError> {
	let tokens = tokenize(Arc::from(rql))?;
	let mut calls = Vec::new();
	let mut is_new_name = true;
	for pair in tokens.as_slice().windows(2) {
		if is_new_name && pair[1].is_operator(Operator::OpenParen) {
			calls.push(tokens.fragment(&pair[0]));
		}
		is_new_name = !pair[0].is_operator(Operator::DoubleColon) && !pair[0].is_keyword(Keyword::Udf);
	}
	Ok(calls)
}

pub(crate) fn scan_calls(body: &mut [Instruction]) -> Result<Vec<Fragment>, ValueError> {
	let mut calls = Vec::new();
	let mut found = Reads::default();
	let mut replaced = HashSet::new();
	let mut depth = 0;
	for instruction in body {
		match instruction {
			Instruction::EnterScope(_) => depth += 1,
			Instruction::ExitScope => depth -= 1,
			Instruction::Call {
				name,
				..
			} => found.calls.push(name.clone()),
			Instruction::AssertBlock(node) => found.calls.extend(calls_in(&node.rql)?),
			Instruction::DefineClosure(closure) => {
				found.calls.extend(scan_calls(Arc::make_mut(&mut closure.body))?)
			}
			Instruction::DefineFunction(function) => {
				found.calls.extend(function.calls.iter().cloned());
				if depth == 0 {
					replaced.insert(function.name.text().to_string());
				}
			}
			other => visit_instruction(other, &mut found)?,
		}
		calls.extend(found.calls.drain(..).filter(|name| !replaced.contains(name.text())));
	}
	Ok(calls)
}

pub(crate) fn hidden_queue_column(name: &str, expression: Expression) -> Expression {
	Expression::Alias(AliasExpression {
		alias: IdentExpression(Fragment::internal(name)),
		expression: Box::new(expression),
		fragment: Fragment::internal(name),
	})
}

pub(crate) fn constant_value(expr: &Expression) -> Result<Option<Value>, ValueError> {
	match expr {
		Expression::Constant(c) => Ok(Some(c.to_value()?)),
		Expression::List(l) => {
			let mut values = Vec::with_capacity(l.expressions.items().len());
			for expression in l.expressions.items() {
				match constant_value(expression)? {
					Some(value) => values.push(value),
					None => return Ok(None),
				}
			}
			Ok(Some(Value::list_literal(values)))
		}
		Expression::Record(r) => {
			let mut fields = Vec::with_capacity(r.fields.len());
			for (name, expression) in &r.fields {
				match constant_value(expression)? {
					Some(value) => fields.push((name.text().to_string(), value)),
					None => return Ok(None),
				}
			}
			Ok(Some(Value::record_literal(fields)))
		}
		_ => Ok(None),
	}
}

impl InstructionCompiler {
	pub(crate) fn new(routines: Routines) -> Self {
		Self {
			routines,
			instructions: Vec::new(),
			loop_stack: Vec::new(),
			scope_depth: 0,
		}
	}

	pub(crate) fn emit(&mut self, instr: Instruction) -> usize {
		let addr = self.instructions.len();
		self.instructions.push(instr);
		addr
	}

	pub(crate) fn emit_output(&mut self) -> usize {
		self.emit(Instruction::Emit {
			column: OUTPUT_COLUMN.to_string(),
		})
	}

	pub(crate) fn current_addr(&self) -> Addr {
		self.instructions.len()
	}

	pub(crate) fn emit_conditional_jump(&mut self, condition: Expression) -> Result<usize, ValueError> {
		self.compile_expression(&condition)?;
		Ok(self.emit(Instruction::JumpIfFalsePop(0)))
	}

	pub(crate) fn compile_plan(&mut self, plan: PhysicalPlan) -> Result<(), ValueError> {
		match plan {
			PhysicalPlan::Declare(node) => self.compile_declare(node)?,
			PhysicalPlan::Assign(node) => self.compile_assign(node)?,
			PhysicalPlan::Append(node) => self.compile_append_plan(node)?,
			PhysicalPlan::Conditional(node) => {
				self.compile_conditional(node)?;
			}
			PhysicalPlan::Loop(node) => {
				self.compile_loop(node)?;
			}
			PhysicalPlan::While(node) => {
				self.compile_while(node)?;
			}
			PhysicalPlan::For(node) => {
				self.compile_for(node)?;
			}
			PhysicalPlan::DefineFunction(node) => self.compile_define_function(node)?,
			PhysicalPlan::CallFunction(node) => self.compile_call_function(node)?,
			PhysicalPlan::Return(node) => self.compile_return(node)?,
			PhysicalPlan::DefineClosure(node) => self.compile_define_closure(node)?,
			plan => self.compile_leaf(plan)?,
		}
		Ok(())
	}

	pub(crate) fn patch_jump(&mut self, idx: usize, addr: Addr) {
		if let Instruction::Jump(ref mut target) = self.instructions[idx] {
			*target = addr;
		}
	}

	pub(crate) fn patch_jump_if_false_pop(&mut self, idx: usize, addr: Addr) {
		if let Instruction::JumpIfFalsePop(ref mut target) = self.instructions[idx] {
			*target = addr;
		}
	}

	pub(crate) fn patch_skip_right(&mut self, idx: usize, addr: Addr) {
		if let Instruction::SkipRight {
			addr: ref mut target,
			..
		} = self.instructions[idx]
		{
			*target = addr;
		}
	}

	pub(crate) fn patch_break_or_continue(&mut self, idx: usize, addr: Addr) {
		match &mut self.instructions[idx] {
			Instruction::Break {
				addr: target,
				..
			} => {
				*target = addr;
			}
			Instruction::Continue {
				addr: target,
				..
			} => {
				*target = addr;
			}
			_ => {}
		}
	}

	pub(crate) fn patch_for_next(&mut self, idx: usize, addr: Addr) {
		if let Instruction::ForNext {
			addr: ref mut target,
			..
		} = self.instructions[idx]
		{
			*target = addr;
		}
	}
}
