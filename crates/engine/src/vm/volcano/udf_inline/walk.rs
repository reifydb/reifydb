// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::expression::{
	Expression,
	binary::{BetweenExpression, InExpression},
	compound::{PrefixExpression, PrefixOperator, TupleExpression},
	constant::{CastExpression, TypeExpression},
};
use reifydb_evaluate::stack::strip_dollar_prefix;
use reifydb_rql::instruction::Instruction;
use reifydb_value::error::ValueError;

use crate::vm::volcano::{
	branch_count::BranchCount,
	udf_inline::{
		End, Inliner, Path,
		expression::{binary, conditional, constant, none_constant, pop_many},
		lookup,
	},
};

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn walk(
		&mut self,
		code: &[Instruction],
		mut pc: usize,
		stop: Option<usize>,
		mut path: Path,
	) -> Result<Option<End>, ValueError> {
		loop {
			if stop == Some(pc) {
				return Ok(Some(End::Reached(path)));
			}
			let Some(instruction) = code.get(pc) else {
				return Ok(None);
			};
			let pushed = match instruction {
				Instruction::Nop => true,
				Instruction::PushConst(value) => match constant(value, &self.fragment) {
					Some(expression) => {
						path.stack.push(expression);
						true
					}
					None => false,
				},
				Instruction::PushNone => {
					path.stack.push(none_constant(&self.fragment));
					true
				}
				Instruction::Pop => path.stack.pop().is_some(),
				Instruction::Dup => match path.stack.last().cloned() {
					Some(top) => {
						path.stack.push(top);
						true
					}
					None => false,
				},
				Instruction::LoadVar(fragment) => {
					match lookup(&path, strip_dollar_prefix(fragment.text())) {
						Some(expression) => {
							path.stack.push(expression);
							true
						}
						None => false,
					}
				}
				Instruction::DeclareVar(fragment) => {
					let name = strip_dollar_prefix(fragment.text());
					match (lookup(&path, name), path.stack.pop(), path.scopes.last_mut()) {
						(None, Some(value), Some(scope)) => {
							scope.push((name.to_string(), value));
							true
						}
						_ => false,
					}
				}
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
				| Instruction::LogicXor => match (path.stack.pop(), path.stack.pop()) {
					(Some(right), Some(left)) => {
						match binary(instruction, left, right, &self.fragment) {
							Some(expression) => {
								path.stack.push(expression);
								true
							}
							None => false,
						}
					}
					_ => false,
				},
				Instruction::Negate | Instruction::LogicNot => match path.stack.pop() {
					Some(operand) => {
						let operator = match instruction {
							Instruction::Negate => {
								PrefixOperator::Minus(self.fragment.clone())
							}
							_ => PrefixOperator::Not(self.fragment.clone()),
						};
						path.stack.push(Expression::Prefix(PrefixExpression {
							operator,
							expression: Box::new(operand),
							fragment: self.fragment.clone(),
						}));
						true
					}
					None => false,
				},
				Instruction::Between => match (path.stack.pop(), path.stack.pop(), path.stack.pop()) {
					(Some(upper), Some(lower), Some(value)) => {
						path.stack.push(Expression::Between(BetweenExpression {
							value: Box::new(value),
							lower: Box::new(lower),
							upper: Box::new(upper),
							fragment: self.fragment.clone(),
						}));
						true
					}
					_ => false,
				},
				Instruction::InList {
					count,
					negated,
				} if *count > 1 => match pop_many(&mut path, *count as usize) {
					Some(items) => match path.stack.pop() {
						Some(value) => {
							path.stack.push(Expression::In(InExpression {
								value: Box::new(value),
								list: Box::new(Expression::Tuple(TupleExpression {
									expressions: items,
									fragment: self.fragment.clone(),
								})),
								negated: *negated,
								fragment: self.fragment.clone(),
							}));
							true
						}
						None => false,
					},
					None => false,
				},
				Instruction::Cast(target) => match path.stack.pop() {
					Some(inner) => {
						path.stack.push(Expression::Cast(CastExpression {
							fragment: self.fragment.clone(),
							expression: Box::new(inner),
							to: TypeExpression {
								fragment: self.fragment.clone(),
								ty: target.value_type.clone(),
								optional: target.optional,
								constraint: None,
							},
						}));
						true
					}
					None => false,
				},
				Instruction::Call {
					name,
					arity,
					is_procedure_call: false,
					type_arguments,
				} if type_arguments.is_empty() => match pop_many(&mut path, *arity as usize) {
					Some(arguments) => match self.call(&path, name, arguments)? {
						Some(expression) => {
							path.stack.push(expression);
							true
						}
						None => false,
					},
					None => false,
				},
				Instruction::EnterScope(_) => {
					path.scopes.push(Vec::new());
					true
				}
				Instruction::ExitScope => path.scopes.len() > 1 && path.scopes.pop().is_some(),
				Instruction::ReturnValue => {
					return Ok(path.stack.pop().map(End::Returned));
				}
				Instruction::EvalScalar(node) => match self.scalar(&path, node)? {
					Some(expression) => {
						path.stack.push(expression);
						true
					}
					None => false,
				},
				Instruction::Emit {
					..
				} if returns_after(code, pc + 1) => {
					return Ok(path.stack.pop().map(End::Returned));
				}
				Instruction::Jump(target)
					if *target > pc && stop.is_none_or(|stop| *target <= stop) =>
				{
					pc = *target;
					continue;
				}
				Instruction::JumpIfFalsePop(target) if *target > pc => {
					let Some(condition) = path.stack.pop() else {
						return Ok(None);
					};
					return self.branch(code, pc, *target, stop, condition, path);
				}
				_ => false,
			};
			if !pushed {
				return Ok(None);
			}
			pc += 1;
		}
	}

	fn branch(
		&mut self,
		code: &[Instruction],
		pc: usize,
		target: usize,
		stop: Option<usize>,
		condition: Expression,
		path: Path,
	) -> Result<Option<End>, ValueError> {
		self.branches = self.branches.next();
		if self.branches > BranchCount::MAX {
			return Ok(None);
		}
		let end = match code.get(target - 1) {
			Some(Instruction::Jump(end)) if *end >= target && stop.is_none_or(|stop| *end <= stop) => *end,
			_ => return Ok(None),
		};
		let depth = path.stack.len();
		let scopes = path.scopes.len();
		let Some(then) = self.walk(code, pc + 1, Some(end), path.clone())? else {
			return Ok(None);
		};
		let Some(otherwise) = self.walk(code, target, Some(end), path)? else {
			return Ok(None);
		};
		match (then, otherwise) {
			(End::Returned(then), End::Returned(otherwise)) => {
				Ok(Some(End::Returned(conditional(condition, then, otherwise, &self.fragment))))
			}
			(End::Returned(then), End::Reached(rest)) => match self.walk(code, end, stop, rest)? {
				Some(End::Returned(otherwise)) => {
					Ok(Some(End::Returned(conditional(condition, then, otherwise, &self.fragment))))
				}
				_ => Ok(None),
			},
			(End::Reached(rest), End::Returned(otherwise)) => match self.walk(code, end, stop, rest)? {
				Some(End::Returned(then)) => {
					Ok(Some(End::Returned(conditional(condition, then, otherwise, &self.fragment))))
				}
				_ => Ok(None),
			},
			(End::Reached(mut then), End::Reached(mut otherwise)) => {
				if then.scopes.len() != scopes || otherwise.scopes.len() != scopes {
					return Ok(None);
				}
				let pushed = (then.stack.len(), otherwise.stack.len());
				let merged = match pushed {
					(a, b) if a == depth && b == depth => then,
					(a, b) if a == depth + 1 && b == depth + 1 => {
						let (Some(when_true), Some(when_false)) =
							(then.stack.pop(), otherwise.stack.pop())
						else {
							return Ok(None);
						};
						then.stack.push(conditional(
							condition,
							when_true,
							when_false,
							&self.fragment,
						));
						then
					}
					_ => return Ok(None),
				};
				self.walk(code, end, stop, merged)
			}
		}
	}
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
