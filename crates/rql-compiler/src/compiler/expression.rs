// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::str::FromStr;

use reifydb_rql_expression::{Expression, compound::PrefixOperator, reference::ParameterExpression};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use crate::compiler::{InstructionCompiler, instruction::constant_value};

impl InstructionCompiler {
	pub(crate) fn compile_expression(&mut self, expr: &Expression) -> Result<(), ValueError> {
		match expr {
			Expression::Constant(c) => {
				let value = c.to_value()?;
				if matches!(value, Value::None { .. }) {
					self.emit(Instruction::PushNone);
				} else {
					self.emit(Instruction::PushConst(value));
				}
			}
			Expression::LiftedLiteral(literal) => {
				self.emit(Instruction::PushLifted {
					index: literal.index,
					negated: literal.negated,
				});
			}
			Expression::Variable(v) => {
				self.emit(Instruction::LoadVar(v.fragment.clone()));
			}
			Expression::Add(a) => {
				self.compile_expression(&a.left)?;
				self.compile_expression(&a.right)?;
				self.emit(Instruction::Add);
			}
			Expression::Sub(s) => {
				self.compile_expression(&s.left)?;
				self.compile_expression(&s.right)?;
				self.emit(Instruction::Sub);
			}
			Expression::Mul(m) => {
				self.compile_expression(&m.left)?;
				self.compile_expression(&m.right)?;
				self.emit(Instruction::Mul);
			}
			Expression::Div(d) => {
				self.compile_expression(&d.left)?;
				self.compile_expression(&d.right)?;
				self.emit(Instruction::Div);
			}
			Expression::Rem(r) => {
				self.compile_expression(&r.left)?;
				self.compile_expression(&r.right)?;
				self.emit(Instruction::Rem);
			}
			Expression::Equal(e) => {
				self.compile_expression(&e.left)?;
				self.compile_expression(&e.right)?;
				self.emit(Instruction::CmpEq);
			}
			Expression::NotEqual(e) => {
				self.compile_expression(&e.left)?;
				self.compile_expression(&e.right)?;
				self.emit(Instruction::CmpNe);
			}
			Expression::GreaterThan(e) => {
				self.compile_expression(&e.left)?;
				self.compile_expression(&e.right)?;
				self.emit(Instruction::CmpGt);
			}
			Expression::GreaterThanEqual(e) => {
				self.compile_expression(&e.left)?;
				self.compile_expression(&e.right)?;
				self.emit(Instruction::CmpGe);
			}
			Expression::LessThan(e) => {
				self.compile_expression(&e.left)?;
				self.compile_expression(&e.right)?;
				self.emit(Instruction::CmpLt);
			}
			Expression::LessThanEqual(e) => {
				self.compile_expression(&e.left)?;
				self.compile_expression(&e.right)?;
				self.emit(Instruction::CmpLe);
			}
			Expression::And(a) => {
				self.compile_expression(&a.left)?;
				self.compile_expression(&a.right)?;
				self.emit(Instruction::LogicAnd);
			}
			Expression::Or(o) => {
				self.compile_expression(&o.left)?;
				self.compile_expression(&o.right)?;
				self.emit(Instruction::LogicOr);
			}
			Expression::Xor(x) => {
				self.compile_expression(&x.left)?;
				self.compile_expression(&x.right)?;
				self.emit(Instruction::LogicXor);
			}
			Expression::Prefix(p) => match &p.operator {
				PrefixOperator::Minus(_) => {
					self.compile_expression(&p.expression)?;
					self.emit(Instruction::Negate);
				}
				PrefixOperator::Not(_) => {
					self.compile_expression(&p.expression)?;
					self.emit(Instruction::LogicNot);
				}
				PrefixOperator::Plus(_) => {
					self.compile_expression(&p.expression)?;
				}
			},
			Expression::Call(c) => {
				let arity = c.args.len();
				let function = self.routines.get_function(c.func.0.text());
				let mut type_arguments = Vec::new();
				for (index, arg) in c.args.iter().enumerate() {
					if let Expression::Column(col) = arg
						&& function.as_ref().is_some_and(|function| {
							function.type_argument_indexes().contains(&index)
						}) && let Ok(ty) = ValueType::from_str(col.0.name.text())
					{
						self.emit(Instruction::PushConst(Value::Type(ty)));
						type_arguments.push((index, col.0.name.clone()));
					} else {
						self.compile_expression(arg)?;
					}
				}
				self.emit(Instruction::Call {
					name: c.func.0.clone(),
					arity: arity as u8,
					is_procedure_call: false,
					type_arguments,
				});
			}
			Expression::Cast(c) => {
				self.compile_expression(&c.expression)?;
				self.emit(Instruction::Cast(TypeSpec {
					value_type: c.to.ty.clone(),
					optional: c.to.optional,
				}));
			}
			Expression::Between(b) => {
				self.compile_expression(&b.value)?;
				self.compile_expression(&b.lower)?;
				self.compile_expression(&b.upper)?;
				self.emit(Instruction::Between);
			}
			Expression::In(i) => {
				self.compile_expression(&i.value)?;

				let items = match i.list.as_ref() {
					Expression::Tuple(t) => t.expressions.as_slice(),
					Expression::List(l) => l.expressions.items(),
					_ => {
						self.compile_expression(&i.list)?;
						self.emit(Instruction::InList {
							count: 1,
							negated: i.negated,
						});
						return Ok(());
					}
				};
				let count = items.len();
				for item in items {
					self.compile_expression(item)?;
				}
				self.emit(Instruction::InList {
					count: count as u16,
					negated: i.negated,
				});
			}
			Expression::If(i) => {
				self.compile_expression(&i.condition)?;
				let false_jump = self.emit(Instruction::JumpIfFalsePop(0));

				self.compile_expression(&i.then_expr)?;
				let end_jump = self.emit(Instruction::Jump(0));

				let else_start = self.current_addr();
				self.patch_jump_if_false_pop(false_jump, else_start);

				let mut end_patches = vec![end_jump];
				for else_if in &i.else_ifs {
					self.compile_expression(&else_if.condition)?;
					let false_jump = self.emit(Instruction::JumpIfFalsePop(0));
					self.compile_expression(&else_if.then_expr)?;
					let end_jump = self.emit(Instruction::Jump(0));
					end_patches.push(end_jump);
					let next_start = self.current_addr();
					self.patch_jump_if_false_pop(false_jump, next_start);
				}

				if let Some(else_expr) = &i.else_expr {
					self.compile_expression(else_expr)?;
				} else {
					self.emit(Instruction::PushNone);
				}

				let end_addr = self.current_addr();
				for patch_idx in end_patches {
					self.patch_jump(patch_idx, end_addr);
				}
			}
			Expression::Parameter(p) => match p {
				ParameterExpression::Ordinal {
					fragment,
				} => {
					self.emit(Instruction::LoadVar(fragment.clone()));
				}
				ParameterExpression::Named {
					fragment,
				} => {
					self.emit(Instruction::LoadVar(fragment.clone()));
				}
			},

			Expression::Tuple(t) => {
				if t.expressions.len() == 1 {
					self.compile_expression(&t.expressions[0])?;
				} else {
					self.emit(Instruction::PushNone);
				}
			}

			Expression::List(_) | Expression::Record(_) => match constant_value(expr)? {
				Some(value) => {
					self.emit(Instruction::PushConst(value));
				}
				None => match expr {
					Expression::List(l) => {
						for expression in l.expressions.items() {
							self.compile_expression(expression)?;
						}
						self.emit(Instruction::MakeList {
							count: l.expressions.items().len(),
						});
					}
					Expression::Record(r) => {
						for (_, expression) in &r.fields {
							self.compile_expression(expression)?;
						}
						self.emit(Instruction::MakeRecord {
							fields: r
								.fields
								.iter()
								.map(|(name, _)| name.text().to_string())
								.collect(),
						});
					}
					_ => unreachable!("only list and record expressions reach this arm"),
				},
			},
			Expression::Map(m) => {
				if m.expressions.len() == 1 {
					match &m.expressions[0] {
						Expression::Alias(a) => {
							self.compile_expression(&a.expression)?;
						}
						other => {
							self.compile_expression(other)?;
						}
					}
				} else {
					self.emit(Instruction::PushNone);
				}
			}
			Expression::FieldAccess(fa) => match fa.object.as_ref() {
				Expression::Variable(var) => {
					self.emit(Instruction::FieldAccess {
						object: var.fragment.clone(),
						field: fa.field.clone(),
					});
				}
				_ => {
					self.compile_expression(&fa.object)?;
					self.emit(Instruction::PushNone);
				}
			},
			Expression::Column(col) => {
				self.emit(Instruction::LoadVar(col.0.name.clone()));
			}
			Expression::IsVariant(_) => unreachable!("a variant test is made only by the enum rewrite"),
			Expression::AccessSource(_)
			| Expression::Alias(_)
			| Expression::Extend(_)
			| Expression::Contains(_) => {
				self.emit(Instruction::PushNone);
			}
		}
		Ok(())
	}
}
