// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem;

use reifydb_rql_evaluate::stack::strip_dollar_prefix;
use reifydb_rql_expression::{
	Expression,
	binary::{BetweenExpression, InExpression},
	compound::{PrefixExpression, PrefixOperator, TupleExpression},
	constant::{CastExpression, TypeExpression},
};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_value::{fragment::Fragment, value::value_type::type_spec::TypeSpec};

use crate::vm::volcano::udf_inline::{
	End, Path,
	expression::{binary, constant, none_constant, pop_many},
	owed::never_fails,
};

enum Status {
	Open,
	Refused,
	Reached,
	Returned(Expression),
}

pub(crate) struct Trace<'a> {
	code: &'a [Instruction],
	pc: usize,
	stop: Option<usize>,
	path: Path,
	status: Status,
}

pub(crate) struct Fork<'a> {
	pub(crate) condition: Expression,
	pub(crate) step: Option<Fragment>,
	pub(crate) code: &'a [Instruction],
	pub(crate) then_start: usize,
	pub(crate) otherwise_start: usize,
	pub(crate) end: usize,
	pub(crate) stop: Option<usize>,
	pub(crate) depth: usize,
	pub(crate) scopes: usize,
}

pub(crate) enum Merged {
	Returned(Expression),
	Reached(Path, usize),
}

impl<'a> Trace<'a> {
	pub(crate) fn new(code: &'a [Instruction], pc: usize, stop: Option<usize>, path: Path) -> Self {
		Self {
			code,
			pc,
			stop,
			path,
			status: Status::Open,
		}
	}

	pub(crate) fn path(&self) -> &Path {
		&self.path
	}

	pub(crate) fn split_path(&mut self) -> (Path, Path) {
		let taken = Path {
			stack: mem::take(&mut self.path.stack),
			scopes: mem::take(&mut self.path.scopes),
			owed: self.path.owed.clone(),
		};
		(taken.clone(), taken)
	}

	pub(crate) fn next_instruction(&mut self) -> Option<&'a Instruction> {
		let Status::Open = self.status else {
			return None;
		};
		if self.is_at_stop() {
			self.status = Status::Reached;
			return None;
		}
		self.code.get(self.pc)
	}

	fn is_at_stop(&self) -> bool {
		self.stop == Some(self.pc)
	}

	pub(crate) fn finish(self) -> Option<End> {
		match self.status {
			Status::Open | Status::Refused => None,
			Status::Reached => Some(End::Reached(self.path)),
			Status::Returned(expression) => Some(End::Returned(expression)),
		}
	}

	pub(crate) fn is_forward(&self, target: usize) -> bool {
		target > self.pc
	}

	pub(crate) fn execute(&mut self, instruction: &Instruction, fragment: &Fragment) {
		match instruction {
			Instruction::ReturnValue => self.return_top(),
			Instruction::Emit {
				..
			} if returns_after(self.code, self.pc + 1) => self.return_top(),
			Instruction::Jump(target) => self.jump(*target),
			_ => self.apply(instruction, fragment),
		}
	}

	fn return_top(&mut self) {
		self.status = match self.path.stack.pop() {
			Some(expression) if self.path.owed.settle([&expression]) => Status::Returned(expression),
			_ => Status::Refused,
		};
	}

	fn jump(&mut self, target: usize) {
		match self.can_jump(target) {
			true => self.pc = target,
			false => self.status = Status::Refused,
		}
	}

	fn can_jump(&self, target: usize) -> bool {
		self.is_forward(target) && self.stop.is_none_or(|stop| target <= stop)
	}

	fn apply(&mut self, instruction: &Instruction, fragment: &Fragment) {
		let applied = self.path.apply(instruction, fragment);
		self.advance(applied);
	}

	fn advance(&mut self, applied: Option<()>) {
		match applied {
			Some(()) => self.pc += 1,
			None => self.status = Status::Refused,
		}
	}

	pub(crate) fn push(&mut self, expression: Option<Expression>) {
		let pushed = self.path.push(expression);
		self.advance(pushed);
	}

	pub(crate) fn is_waiting(&self) -> bool {
		self.path.stack.len() > 1
	}

	pub(crate) fn swap_top(&mut self, value: Expression) -> Option<Expression> {
		self.path.stack.last_mut().map(|top| mem::replace(top, value))
	}

	pub(crate) fn pop_condition(&mut self) -> Option<Expression> {
		let condition = self.path.stack.pop()?;
		self.path.owed.settle([&condition]).then_some(condition)
	}

	pub(crate) fn pop_arguments(&mut self, arity: u8) -> Option<Vec<Expression>> {
		pop_many(&mut self.path, usize::from(arity))
	}

	pub(crate) fn find_fork(
		&self,
		condition: Expression,
		step: Option<Fragment>,
		target: usize,
	) -> Option<Fork<'a>> {
		let end = match self.code.get(target - 1) {
			Some(Instruction::Jump(end)) if *end >= target && self.stop.is_none_or(|stop| *end <= stop) => {
				*end
			}
			_ => return None,
		};
		Some(Fork {
			condition,
			step,
			code: self.code,
			then_start: self.pc + 1,
			otherwise_start: target,
			end,
			stop: self.stop,
			depth: self.path.stack.len(),
			scopes: self.path.scopes.len(),
		})
	}

	pub(crate) fn follow(&mut self, merged: Option<Merged>) {
		match merged {
			Some(Merged::Returned(expression)) => self.status = Status::Returned(expression),
			Some(Merged::Reached(path, pc)) => {
				self.path = path;
				self.pc = pc;
			}
			None => self.status = Status::Refused,
		}
	}
}

impl Path {
	fn apply(&mut self, instruction: &Instruction, fragment: &Fragment) -> Option<()> {
		match instruction {
			Instruction::Nop => Some(()),
			Instruction::SkipRight {
				..
			} => Some(()),
			Instruction::Pop
			| Instruction::Emit {
				..
			} => self.drop_top(),
			Instruction::DeclareVar(name) => self.declare(name),
			Instruction::EnterScope(_) => self.enter_scope(),
			Instruction::ExitScope => self.exit_scope(),
			_ => self.push_produced(instruction, fragment),
		}
	}

	fn drop_top(&mut self) -> Option<()> {
		let dropped = self.stack.pop()?;
		never_fails(&dropped).then_some(())
	}

	fn declare(&mut self, name: &Fragment) -> Option<()> {
		let name = strip_dollar_prefix(name.text());
		match (self.stack.pop(), self.scopes.last_mut()) {
			(Some(value), Some(scope)) => {
				self.owed.add(&value);
				scope.push((name.to_string(), value));
				Some(())
			}
			_ => None,
		}
	}

	fn enter_scope(&mut self) -> Option<()> {
		self.scopes.push(Vec::new());
		Some(())
	}

	fn exit_scope(&mut self) -> Option<()> {
		match self.scopes.len() {
			0 | 1 => None,
			_ => self.scopes.pop().map(drop),
		}
	}

	fn push_produced(&mut self, instruction: &Instruction, fragment: &Fragment) -> Option<()> {
		let produced = self.produce(instruction, fragment);
		self.push(produced)
	}

	fn push(&mut self, expression: Option<Expression>) -> Option<()> {
		self.stack.push(expression?);
		Some(())
	}

	fn produce(&mut self, instruction: &Instruction, fragment: &Fragment) -> Option<Expression> {
		match instruction {
			Instruction::PushConst(value) => constant(value, fragment),
			Instruction::PushNone => produce_none(fragment),
			Instruction::Dup => self.copy_top(),
			Instruction::Add
			| Instruction::Sub
			| Instruction::Mul
			| Instruction::Div
			| Instruction::Rem
			| Instruction::CmpEq
			| Instruction::CmpNe
			| Instruction::CmpLt
			| Instruction::CmpLe
			| Instruction::CmpGt
			| Instruction::CmpGe
			| Instruction::LogicAnd
			| Instruction::LogicOr
			| Instruction::LogicXor => self.combine(instruction, fragment),
			Instruction::Negate => self.negate(fragment),
			Instruction::LogicNot => self.invert(fragment),
			Instruction::Between => self.between(fragment),
			Instruction::InList {
				..
			} => self.in_list(instruction, fragment),
			Instruction::Cast(target) => self.cast(target, fragment),
			_ => None,
		}
	}

	fn copy_top(&self) -> Option<Expression> {
		self.stack.last().cloned()
	}

	fn combine(&mut self, instruction: &Instruction, fragment: &Fragment) -> Option<Expression> {
		let right = self.stack.pop()?;
		let left = self.stack.pop()?;
		binary(instruction, left, right, fragment)
	}

	fn negate(&mut self, fragment: &Fragment) -> Option<Expression> {
		let operand = self.stack.pop()?;
		Some(Expression::Prefix(PrefixExpression {
			operator: PrefixOperator::Minus(fragment.clone()),
			expression: Box::new(operand),
			fragment: fragment.clone(),
		}))
	}

	fn invert(&mut self, fragment: &Fragment) -> Option<Expression> {
		let operand = self.stack.pop()?;
		Some(Expression::Prefix(PrefixExpression {
			operator: PrefixOperator::Not(fragment.clone()),
			expression: Box::new(operand),
			fragment: fragment.clone(),
		}))
	}

	fn between(&mut self, fragment: &Fragment) -> Option<Expression> {
		let upper = self.stack.pop()?;
		let lower = self.stack.pop()?;
		let value = self.stack.pop()?;
		Some(Expression::Between(BetweenExpression {
			value: Box::new(value),
			lower: Box::new(lower),
			upper: Box::new(upper),
			fragment: fragment.clone(),
		}))
	}

	fn in_list(&mut self, instruction: &Instruction, fragment: &Fragment) -> Option<Expression> {
		let Instruction::InList {
			count: count @ 2..,
			negated,
		} = instruction
		else {
			return None;
		};
		let items = pop_many(self, usize::from(*count))?;
		let value = self.stack.pop()?;
		Some(Expression::In(InExpression {
			value: Box::new(value),
			list: Box::new(Expression::Tuple(TupleExpression {
				expressions: items,
				fragment: fragment.clone(),
			})),
			negated: *negated,
			fragment: fragment.clone(),
		}))
	}

	fn cast(&mut self, target: &TypeSpec, fragment: &Fragment) -> Option<Expression> {
		let inner = self.stack.pop()?;
		Some(Expression::Cast(CastExpression {
			fragment: fragment.clone(),
			expression: Box::new(inner),
			to: TypeExpression {
				fragment: fragment.clone(),
				ty: target.value_type.clone(),
				optional: target.optional,
				constraint: None,
			},
		}))
	}
}

fn produce_none(fragment: &Fragment) -> Option<Expression> {
	Some(none_constant(fragment))
}

fn returns_after(code: &[Instruction], mut pc: usize) -> bool {
	loop {
		match code.get(pc) {
			None | Some(Instruction::Halt) => return true,
			Some(Instruction::Nop) | Some(Instruction::ExitScope) => pc += 1,
			Some(Instruction::Jump(target)) if *target > pc => pc = *target,
			_ => return false,
		}
	}
}
