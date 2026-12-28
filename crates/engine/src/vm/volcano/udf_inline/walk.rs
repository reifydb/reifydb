// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_evaluate::stack::strip_dollar_prefix;
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{instruction::Instruction, nodes::ScalarNode};
use reifydb_value::{error::ValueError, fragment::Fragment};

use crate::vm::volcano::{
	branch_count::BranchCount,
	udf_inline::{
		End, Inliner, Path,
		expression::conditional,
		owed::never_fails,
		trace::{Fork, Merged, Trace},
	},
};

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn walk(
		&mut self,
		code: &[Instruction],
		pc: usize,
		stop: Option<usize>,
		path: Path,
	) -> Result<Option<End>, ValueError> {
		let mut trace = Trace::new(code, pc, stop, path);
		while let Some(instruction) = trace.next_instruction() {
			self.execute(&mut trace, instruction)?;
		}
		let end = trace.finish();
		Ok(end)
	}

	fn execute(&mut self, trace: &mut Trace<'_>, instruction: &Instruction) -> Result<(), ValueError> {
		match instruction {
			Instruction::Call {
				name,
				arity,
				is_procedure_call: false,
				type_arguments,
			} if type_arguments.is_empty() => self.execute_call(trace, name, *arity)?,
			Instruction::LoadVar(name) => self.execute_load(trace, name),
			Instruction::EvalScalar(node) => self.execute_scalar(trace, node)?,
			Instruction::JumpIfFalsePop(target) if trace.is_forward(*target) => {
				self.execute_branch(trace, *target)?
			}
			_ => trace.execute(instruction, &self.fragment),
		}
		Ok(())
	}

	fn execute_call(&mut self, trace: &mut Trace<'_>, name: &Fragment, arity: u8) -> Result<(), ValueError> {
		let arguments = trace.pop_arguments(arity);
		let path = trace.path();
		let called = self.call_popped(path, name, arguments)?;
		trace.push(called);
		Ok(())
	}

	fn call_popped(
		&mut self,
		path: &Path,
		name: &Fragment,
		arguments: Option<Vec<Expression>>,
	) -> Result<Option<Expression>, ValueError> {
		let Some(arguments) = arguments else {
			return Ok(None);
		};
		self.call(path, name, arguments)
	}

	fn execute_load(&mut self, trace: &mut Trace<'_>, name: &Fragment) {
		let value = self.variable(trace.path(), strip_dollar_prefix(name.text()));
		trace.push(value);
	}

	fn execute_scalar(&mut self, trace: &mut Trace<'_>, node: &ScalarNode) -> Result<(), ValueError> {
		let path = trace.path();
		let value = self.scalar(path, node)?;
		trace.push(value);
		Ok(())
	}

	fn execute_branch(&mut self, trace: &mut Trace<'_>, target: usize) -> Result<(), ValueError> {
		let merged = self.walk_branches(trace, target)?;
		trace.follow(merged);
		Ok(())
	}

	fn walk_branches(&mut self, trace: &mut Trace<'_>, target: usize) -> Result<Option<Merged>, ValueError> {
		let Some(condition) = trace.pop_condition() else {
			return Ok(None);
		};
		let branches = self.branches.next();
		self.branches = branches;
		if self.has_too_many_branches() {
			return Ok(None);
		}
		let Some(fork) = trace.find_fork(condition, target) else {
			return Ok(None);
		};
		let (then_path, otherwise_path) = trace.split_path();
		let end = Some(fork.end);
		let Some(then) = self.walk(fork.code, fork.then_start, end, then_path)? else {
			return Ok(None);
		};
		let Some(otherwise) = self.walk(fork.code, fork.otherwise_start, end, otherwise_path)? else {
			return Ok(None);
		};
		self.merge(fork, then, otherwise)
	}

	fn has_too_many_branches(&self) -> bool {
		self.branches > BranchCount::MAX
	}

	fn merge(&mut self, fork: Fork<'_>, then: End, otherwise: End) -> Result<Option<Merged>, ValueError> {
		match (then, otherwise) {
			(End::Returned(then), End::Returned(otherwise)) => self.merge_returned(fork, then, otherwise),
			(End::Returned(then), End::Reached(rest)) => self.finish_otherwise(fork, then, rest),
			(End::Reached(rest), End::Returned(otherwise)) => self.finish_then(fork, rest, otherwise),
			(End::Reached(then), End::Reached(otherwise)) => self.merge_reached(fork, then, otherwise),
		}
	}

	fn merge_returned(
		&self,
		fork: Fork<'_>,
		then: Expression,
		otherwise: Expression,
	) -> Result<Option<Merged>, ValueError> {
		Ok(Some(Merged::Returned(conditional(fork.condition, then, otherwise, &self.fragment))))
	}

	fn finish_otherwise(
		&mut self,
		fork: Fork<'_>,
		then: Expression,
		rest: Path,
	) -> Result<Option<Merged>, ValueError> {
		let Some(End::Returned(otherwise)) = self.walk(fork.code, fork.end, fork.stop, rest)? else {
			return Ok(None);
		};
		self.merge_returned(fork, then, otherwise)
	}

	fn finish_then(
		&mut self,
		fork: Fork<'_>,
		rest: Path,
		otherwise: Expression,
	) -> Result<Option<Merged>, ValueError> {
		let Some(End::Returned(then)) = self.walk(fork.code, fork.end, fork.stop, rest)? else {
			return Ok(None);
		};
		self.merge_returned(fork, then, otherwise)
	}

	fn merge_reached(
		&self,
		fork: Fork<'_>,
		mut then: Path,
		mut otherwise: Path,
	) -> Result<Option<Merged>, ValueError> {
		if then.scopes.len() != fork.scopes || otherwise.scopes.len() != fork.scopes {
			return Ok(None);
		}
		match (then.stack.len(), otherwise.stack.len()) {
			(then_depth, otherwise_depth)
				if then_depth == fork.depth
					&& otherwise_depth == fork.depth && never_fails(&fork.condition)
					&& then.owed.is_empty() && otherwise.owed.is_empty() => {}
			(then_depth, otherwise_depth)
				if then_depth == fork.depth + 1 && otherwise_depth == fork.depth + 1 =>
			{
				let (Some(when_true), Some(when_false)) = (then.stack.pop(), otherwise.stack.pop())
				else {
					return Ok(None);
				};
				if !then.owed.settle([&when_true]) || !otherwise.owed.settle([&when_false]) {
					return Ok(None);
				}
				then.stack.push(conditional(fork.condition, when_true, when_false, &self.fragment));
			}
			_ => return Ok(None),
		}
		Ok(Some(Merged::Reached(then, fork.end)))
	}
}
