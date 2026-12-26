// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::internal_error;
use reifydb_rql_expression::{
	Expression,
	binary::{BetweenExpression, InExpression},
	compound::{PrefixOperator, TupleExpression},
};
use reifydb_rql_plan::instruction::Instruction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::value_type::{ValueType, type_spec::TypeSpec},
};

use crate::{
	error::EvaluateError,
	stack::{
		infer::{
			Body, Infer, OPERATOR, State, Step, Typed,
			expression::{Arith, Compare, arith, compare, operand},
			types::{
				column_of, constant, element_of, end_of, field_of, layout_columns, named, spec_field,
				typed_field, untyped, value_type_of,
			},
		},
		strip_dollar_prefix,
	},
};

impl<'c, 'a> Infer<'c, 'a> {
	pub(crate) fn step(
		&mut self,
		body: &Body<'_>,
		pc: usize,
		instruction: &Instruction,
		mut state: State,
	) -> Result<Step, ValueError> {
		let next = pc + 1;
		match instruction {
			Instruction::Nop => {}
			Instruction::Halt => return Ok(Step::Result(end_of(&state)?)),
			Instruction::PushConst(value) => state.stack.push(constant(value)?),
			Instruction::PushLifted {
				index,
				..
			} => {
				return Err(internal_error!(
					"lifted literal {} reached type inference before the copy step restored it",
					index
				));
			}
			Instruction::PushNone => state.stack.push(Typed::Column(untyped())),
			Instruction::Pop => {
				state.pop()?;
			}
			Instruction::Dup => {
				let top = state.pop()?;
				state.stack.push(top.clone());
				state.stack.push(top);
			}
			Instruction::LoadVar(fragment) => {
				let name = strip_dollar_prefix(fragment.text());
				let typed = self.lookup(&state, name, fragment)?;
				state.stack.push(typed);
			}
			Instruction::StoreVar(fragment) => {
				let name = strip_dollar_prefix(fragment.text());
				let typed = named(state.pop()?, name);
				if !state.reassign(name, typed.clone()) {
					if self.ctx.symbols.get(name).is_none() {
						return Err(EvaluateError::VariableNotFound {
							name: name.to_string(),
						}
						.into());
					}
					if let Some(global) = state.scopes.first_mut() {
						global.push((name.to_string(), typed));
					}
				}
			}
			Instruction::DeclareVar(fragment) => {
				let name = strip_dollar_prefix(fragment.text());
				let typed = named(state.pop()?, name);
				state.declare(name.to_string(), typed);
			}
			Instruction::FieldAccess {
				object,
				field,
			} => {
				let name = strip_dollar_prefix(object.text());
				let typed = self.lookup(&state, name, object)?;
				state.stack.push(Typed::Column(field_of(&typed, name, field.text())?));
			}
			Instruction::Add => self.binary(&mut state, arith(Arith::Add))?,
			Instruction::Sub => self.binary(&mut state, arith(Arith::Sub))?,
			Instruction::Mul => self.binary(&mut state, arith(Arith::Mul))?,
			Instruction::Div => self.binary(&mut state, arith(Arith::Div))?,
			Instruction::Rem => self.binary(&mut state, arith(Arith::Rem))?,
			Instruction::CmpEq => self.binary(&mut state, compare(Compare::Eq))?,
			Instruction::CmpNe => self.binary(&mut state, compare(Compare::Ne))?,
			Instruction::CmpLt => self.binary(&mut state, compare(Compare::Lt))?,
			Instruction::CmpLe => self.binary(&mut state, compare(Compare::Le))?,
			Instruction::CmpGt => self.binary(&mut state, compare(Compare::Gt))?,
			Instruction::CmpGe => self.binary(&mut state, compare(Compare::Ge))?,
			Instruction::LogicAnd => self.binary(&mut state, compare(Compare::And))?,
			Instruction::LogicOr => self.binary(&mut state, compare(Compare::Or))?,
			Instruction::LogicXor => self.binary(&mut state, compare(Compare::Xor))?,
			Instruction::Negate => {
				self.prefix(&mut state, PrefixOperator::Minus(Fragment::internal(OPERATOR)))?
			}
			Instruction::LogicNot => {
				self.prefix(&mut state, PrefixOperator::Not(Fragment::internal(OPERATOR)))?
			}
			Instruction::Between => {
				let upper = column_of(&state.pop()?)?;
				let lower = column_of(&state.pop()?)?;
				let value = column_of(&state.pop()?)?;
				let expression = Expression::Between(BetweenExpression {
					value: operand("value"),
					lower: operand("lower"),
					upper: operand("upper"),
					fragment: Fragment::internal(OPERATOR),
				});
				let field = self.bound(
					expression,
					vec![("value", value), ("lower", lower), ("upper", upper)],
				)?;
				state.stack.push(Typed::Column(field));
			}
			Instruction::InList {
				count,
				negated,
			} => {
				let mut items = Vec::with_capacity(*count as usize);
				for _ in 0..*count {
					items.push(column_of(&state.pop()?)?);
				}
				items.reverse();
				let value = column_of(&state.pop()?)?;
				let names: Vec<String> = (0..items.len()).map(|index| format!("item{index}")).collect();
				let expression = Expression::In(InExpression {
					value: operand("value"),
					list: Box::new(Expression::Tuple(TupleExpression {
						expressions: names.iter().map(|name| *operand(name)).collect(),
						fragment: Fragment::internal(OPERATOR),
					})),
					negated: *negated,
					fragment: Fragment::internal(OPERATOR),
				});
				let mut operands = vec![("value", value)];
				operands.extend(names.iter().map(String::as_str).zip(items));
				state.stack.push(Typed::Column(self.bound(expression, operands)?));
			}
			Instruction::MakeList {
				count,
			} => {
				let mut items = Vec::with_capacity(*count);
				for _ in 0..*count {
					items.push(value_type_of(&state.pop()?)?);
				}
				items.reverse();
				state.stack.push(Typed::Column(typed_field(
					"value",
					ValueType::list(TypeSpec::bare(ValueType::list_element_of(items))),
				)));
			}
			Instruction::MakeRecord {
				fields,
			} => {
				let mut items = Vec::with_capacity(fields.len());
				for _ in 0..fields.len() {
					items.push(value_type_of(&state.pop()?)?);
				}
				items.reverse();
				let record = ValueType::record(
					fields.iter().cloned().zip(items.into_iter().map(TypeSpec::bare)).collect(),
				);
				state.stack.push(Typed::Column(typed_field("value", record)));
			}
			Instruction::Cast(target) => {
				let field = column_of(&state.pop()?)?;
				state.stack.push(Typed::Column(spec_field(&field.name, target.clone())));
			}
			Instruction::Jump(addr) => return Ok(Step::Next(vec![(*addr, state)])),
			Instruction::JumpIfFalsePop(addr) | Instruction::JumpIfTruePop(addr) => {
				state.pop()?;
				return Ok(Step::Next(vec![(*addr, state.clone()), (next, state)]));
			}
			Instruction::EnterScope(_) => state.scopes.push(Vec::new()),
			Instruction::ExitScope => {
				if state.scopes.len() > 1 {
					state.scopes.pop();
				}
			}
			Instruction::Break {
				exit_scopes,
				addr,
			} => {
				for _ in 1..*exit_scopes {
					if state.scopes.len() > 1 {
						state.scopes.pop();
					}
				}
				state.exit_scope_keeping_new_names();
				return Ok(Step::Next(vec![(*addr, state)]));
			}
			Instruction::Continue {
				exit_scopes,
				addr,
			} => {
				for _ in 0..*exit_scopes {
					if state.scopes.len() > 1 {
						state.scopes.pop();
					}
				}
				return Ok(Step::Next(vec![(*addr, state)]));
			}
			Instruction::ForInit {
				variable_name,
			} => {
				let element = element_of(&state.pop()?)?;
				state.declare(
					format!("__for_{}", variable_name.text()),
					Typed::Iterator(Box::new(element)),
				);
			}
			Instruction::ForNext {
				variable_name,
				addr,
			} => {
				let Some(Typed::Iterator(element)) =
					state.get(&format!("__for_{}", variable_name.text())).cloned()
				else {
					return Ok(Step::Next(vec![(*addr, state)]));
				};
				let done = state.clone();
				state.declare(strip_dollar_prefix(variable_name.text()).to_string(), *element);
				return Ok(Step::Next(vec![(*addr, done), (next, state)]));
			}
			Instruction::DefineFunction(function) => {
				let name = function.name.text().to_string();
				state.functions.retain(|(key, _)| *key != name);
				state.functions.push((name, pc));
			}
			Instruction::DefineClosure(def) => {
				let def = self
					.closures
					.entry((body.instructions.as_ptr() as usize, pc))
					.or_insert_with(|| Arc::new(def.clone()))
					.clone();
				let mut captured = Vec::new();
				for name in &def.captures {
					let name = strip_dollar_prefix(name.text());
					if let Ok(typed) = self.lookup(&state, name, &Fragment::internal(name)) {
						captured.push((name.to_string(), typed));
					}
				}
				state.stack.push(Typed::Closure {
					def,
					captured,
				});
			}
			Instruction::Call {
				name,
				arity,
				type_arguments,
				..
			} => {
				let mut arguments = Vec::with_capacity(*arity as usize);
				for _ in 0..*arity {
					arguments.push(state.pop()?);
				}
				arguments.reverse();
				let typed = self.call_named(body, &state, name, arguments, type_arguments)?;
				state.stack.push(typed);
			}
			Instruction::ReturnValue => return Ok(Step::Result(column_of(&state.pop()?)?)),
			Instruction::ReturnVoid => return Ok(Step::Result(untyped())),
			Instruction::Emit {
				..
			} => {
				if let Some(top) = state.stack.pop() {
					state.emitted = Some(top);
				}
			}
			Instruction::Append {
				target,
			} => {
				let name = strip_dollar_prefix(target.text());
				let typed = state.pop()?;
				if state.get(name).is_none() && self.ctx.symbols.get(name).is_none() {
					state.declare(name.to_string(), typed);
				}
			}
			Instruction::Query(plan) => {
				let variables = self.variables(&state)?;
				let schema = layout_columns(&self.typer.query(plan, &variables)?);
				state.stack.push(Typed::Frame(schema));
			}
			Instruction::EvalScalar(node) => {
				let typed = self.scalar(&state, node)?;
				state.stack.push(typed);
			}
			other => return Err(self.typer.statement(other)),
		}
		Ok(Step::Next(vec![(next, state)]))
	}
}
