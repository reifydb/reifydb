// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod arith;
mod compare;

use std::mem;

use reifydb_codec::{nesting_depth::NestingDepth, row::view::Row};
use reifydb_model::{
	internal_error,
	value::cast::{cast_scalar, convert::TargetConvert},
};
use reifydb_routine_abi::{context::FunctionContext, value_call::call_value};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::{BinaryOp, RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	reifydb_assertions,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	expression::{
		compare::{compare_widened, decimal_unscaled, widen_value},
		compile::{enforce_value_constraint, is_truthy, list_contains, wrap_cast_error},
	},
	memory::HeldMemory,
	tree::{
		Call, Compare, Item, Kind, Logic, Members, Node, Tree,
		cell::{Shape, conforms, refit},
		eval::{
			arith::{compare_whole, prefix_value},
			compare::{bound, compare_texts, compare_values},
		},
	},
};

pub(crate) struct Run<'a> {
	pub(crate) statement: &'a StatementContext,
	pub(crate) memory: &'a HeldMemory,
}

impl Tree {
	pub fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		let run = Run {
			statement,
			memory: &self.memory,
		};
		self.root.eval(row, &run)
	}
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
pub(crate) fn assert_declared_type(
	what: &str,
	fragment: &Fragment,
	answered: Option<&ValueType>,
	declared: &FieldType,
) {
	reifydb_assertions! {
		let answered = answered.cloned();
		let declared_type = Some(declared.value_type.clone());
		assert_eq!(
			answered,
			declared_type,
			"{what} at {:?}: the kernel answered {answered:?}, the plan declared {declared:?}",
			fragment.text()
		);
	}
}

pub(crate) fn enum_text(value: &Value) -> Option<String> {
	match value {
		Value::Enum(value, _) => Some(value.variant.to_lowercase()),
		Value::Utf8(value) => Some(value.to_lowercase()),
		_ => None,
	}
}

fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

fn truth(value: &Value) -> Result<Option<bool>, ValueError> {
	match value {
		Value::Bool(value) => Ok(Some(*value)),
		Value::None {
			..
		} => Ok(None),
		other => Err(internal_error!("a logical operand answered a value of type {}", other.get_type())),
	}
}

fn expected_single_column(columns: usize) -> ValueError {
	TypeError::Runtime {
		kind: RuntimeErrorKind::ExpectedSingleColumn {
			actual: columns,
		},
		message: "expression produces more than one column where one is required".to_string(),
	}
	.into()
}

fn field_not_found(field: &str) -> ValueError {
	TypeError::Runtime {
		kind: RuntimeErrorKind::FieldNotFound {
			variable: "<expression>".to_string(),
			field: field.to_string(),
			available: vec![],
		},
		message: format!("Field '{}' not found on variable '<expression>'", field),
	}
	.into()
}

impl Node {
	pub(crate) fn eval(&self, row: &Row, run: &Run<'_>) -> Result<Value, ValueError> {
		self.compute(row, run).map(|value| self.answer(value))
	}

	fn answer(&self, value: Value) -> Value {
		match (&self.shape, value) {
			(
				_,
				Value::None {
					..
				},
			) => self.none.clone(),
			(Shape::Any(_), Value::Any(value)) => Value::Any(value),
			(Shape::Any(_), value) => Value::Any(Box::new(value)),
			(_, value) => value,
		}
	}

	pub(crate) fn into_item(mut self) -> Item {
		match mem::replace(&mut self.kind, Kind::Projection(Vec::new())) {
			Kind::Constant(value) => Item::Value(self.answer(value)),
			kind => {
				self.kind = kind;
				Item::Node(Box::new(self))
			}
		}
	}

	fn bool_none(&self) -> Value {
		Value::None {
			inner: ValueType::Bool,
		}
	}

	fn compute(&self, row: &Row, run: &Run<'_>) -> Result<Value, ValueError> {
		match &self.kind {
			Kind::Slot(slot) => Ok(row.value(*slot)),
			Kind::Constant(value) => Ok(value.clone()),
			Kind::Arith {
				op,
				how,
				left,
				right,
				arith,
				fragment,
			} => {
				let left_value = left.eval(row, run)?;
				let _held = run.memory.hold_operand(&left_value)?;
				let right_value = right.eval(row, run)?;
				how.eval(arith, *op, (&left_value, &left.shape), (&right_value, &right.shape), fragment)
			}
			Kind::Prefix {
				operator,
				inner,
				fragment,
			} => {
				let value = inner.eval(row, run)?;
				conforms(&inner.shape, &value)?;
				prefix_value(operator, &value, &inner.shape, fragment)?.ok_or_else(|| {
					internal_error!(
						"a prefix operator has no runtime form for {}",
						value.get_type()
					)
				})
			}
			Kind::Not(inner) => Ok(match truth(&inner.eval(row, run)?)? {
				Some(value) => Value::Bool(!value),
				None => self.bool_none(),
			}),
			Kind::Logic {
				op,
				left,
				right,
			} => {
				let decides = matches!(op, Logic::Or);
				let left = truth(&left.eval(row, run)?)?;
				if left == Some(decides) {
					return Ok(Value::Bool(decides));
				}
				let right = truth(&right.eval(row, run)?)?;
				Ok(match (left, right) {
					(_, Some(right)) if right == decides => Value::Bool(decides),
					(Some(_), Some(_)) => Value::Bool(!decides),
					_ => self.bool_none(),
				})
			}
			Kind::Xor {
				left,
				right,
			} => {
				let left = truth(&left.eval(row, run)?)?;
				let right = truth(&right.eval(row, run)?)?;
				Ok(match (left, right) {
					(Some(left), Some(right)) => Value::Bool(left ^ right),
					_ => self.bool_none(),
				})
			}
			Kind::Compare {
				op,
				how,
				left,
				right,
			} => {
				let left_value = left.eval(row, run)?;
				let _held = run.memory.hold_operand(&left_value)?;
				let right_value = right.eval(row, run)?;
				if is_none(&left_value) || is_none(&right_value) {
					return Ok(self.bool_none());
				}
				match how {
					Compare::Direct => {
						Ok(Value::Bool(compare_values(op, &left_value, &right_value)?))
					}
					Compare::EnumText => match (enum_text(&left_value), enum_text(&right_value)) {
						(Some(left), Some(right)) => {
							Ok(Value::Bool(compare_texts(op, &left, &right)?))
						}
						_ => Err(internal_error!(
							"an enum comparison read a value that is not text"
						)),
					},
					Compare::Widen(target) => {
						let whole = compare_whole(
							op,
							(&left_value, &left.shape),
							(&right_value, &right.shape),
						)?;
						match whole {
							Some(answer) => Ok(Value::Bool(answer)),
							None => Ok(Value::Bool(compare_widened(
								op,
								refit(left_value, &left.shape)?,
								refit(right_value, &right.shape)?,
								target,
							)?)),
						}
					}
				}
			}
			Kind::Between {
				value,
				lower,
				upper,
				targets: (lower_target, upper_target),
			} => {
				let evaluated = refit(value.eval(row, run)?, &value.shape)?;
				let _held = run.memory.hold_operand(&evaluated)?;
				let low = refit(lower.eval(row, run)?, &lower.shape)?;
				let _held_low = run.memory.hold_operand(&low)?;
				let high = refit(upper.eval(row, run)?, &upper.shape)?;
				let ge = bound(&BinaryOp::GreaterThanEqual, &evaluated, low, lower_target)?;
				let le = bound(&BinaryOp::LessThanEqual, &evaluated, high, upper_target)?;
				Ok(match (ge, le) {
					(Some(false), _) | (_, Some(false)) => Value::Bool(false),
					(Some(true), Some(true)) => Value::Bool(true),
					_ => self.bool_none(),
				})
			}
			Kind::Cast {
				inner,
				to,
				constraint,
				target,
				fragment,
			} => {
				let value = inner.eval(row, run)?;
				let casted = match !is_none(&value) && inner.shape.value_type() == Some(to) {
					true => value,
					false => {
						let convert = TargetConvert {
							target: target.as_ref(),
						};
						cast_scalar(convert, value, to.clone(), fragment)
							.map_err(|error| wrap_cast_error(error, fragment.clone(), to))?
					}
				};
				enforce_value_constraint(&casted, to, constraint, fragment)?;
				assert_declared_type("cast", fragment, Some(to), &self.field.1);
				Ok(casted)
			}
			Kind::Widen {
				inner,
				target,
			} => widen_value(inner.eval(row, run)?, target),
			Kind::If {
				arms,
				otherwise,
			} => {
				for (condition, branch) in arms {
					if is_truthy(&condition.eval(row, run)?) {
						return branch.eval(row, run);
					}
				}
				match otherwise {
					Some(branch) => branch.eval(row, run),
					None => Ok(self.none.clone()),
				}
			}
			Kind::AnyOf {
				tests,
				negated,
			} => {
				let mut found = Some(false);
				for test in tests {
					match truth(&test.eval(row, run)?)? {
						Some(true) => {
							found = Some(true);
							break;
						}
						Some(false) => {}
						None => found = None,
					}
				}
				Ok(match found {
					Some(found) => Value::Bool(found != *negated),
					None => self.bool_none(),
				})
			}
			Kind::Member {
				value,
				members,
				has_none,
				negated,
			} => {
				let found = match members {
					Members::Never => None,
					Members::EnumText(items) => {
						enum_text(&value.eval(row, run)?).map(|text| items.contains(&text))
					}
					Members::Target {
						precision,
						scale,
						items,
					} => {
						let evaluated = value.eval(row, run)?;
						match is_none(&evaluated) {
							true => None,
							false => {
								let key = decimal_unscaled(
									&refit(evaluated, &value.shape)?,
									*precision,
									*scale,
								)?;
								Some(items.contains(&key))
							}
						}
					}
					Members::Values {
						target,
						items,
					} => {
						let evaluated = value.eval(row, run)?;
						match is_none(&evaluated) {
							true => None,
							false => {
								let key = widen_value(
									refit(evaluated, &value.shape)?,
									target,
								)?;
								match (is_none(&key), items.contains(&key)) {
									(true, _) => None,
									(false, found) => Some(found),
								}
							}
						}
					}
				};
				let found = match (found, has_none) {
					(Some(false), true) => None,
					(found, _) => found,
				};
				Ok(match found {
					Some(found) => Value::Bool(found != *negated),
					None => self.bool_none(),
				})
			}
			Kind::Contains {
				value,
				items,
			} => {
				let list = value.eval(row, run)?;
				let _held = run.memory.hold_operand(&list)?;
				let mut contained = true;
				for item in items {
					let element = refit(item.eval(row, run)?, &item.shape)?;
					contained &= list_contains(&list, &element);
				}
				Ok(Value::Bool(contained))
			}
			Kind::Construct {
				shape,
				items,
				built,
			} => {
				let evaluated = items.iter().map(|item| match item {
					Item::Value(value) => Ok(value.clone()),
					Item::Node(node) => node.eval(row, run),
				});
				let values = run.memory.collect(items.len(), evaluated)?;
				NestingDepth::check(&values)?;
				Ok(shape.value(values, built.clone()))
			}
			Kind::Projection(columns) => {
				for column in columns {
					column.eval(row, run)?;
				}
				Err(expected_single_column(columns.len()))
			}
			Kind::FieldAccess {
				object,
				field,
			} => {
				object.eval(row, run)?;
				Err(field_not_found(field))
			}
			Kind::IsVariant {
				slot,
				tag,
			} => match row.value(*slot) {
				Value::Uint8(value) => Ok(Value::Bool(value == *tag)),
				Value::None {
					..
				} => Ok(self.bool_none()),
				other => Err(internal_error!(
					"a tag column answered a value of type {}",
					other.get_type()
				)),
			},
			Kind::Call(call) => call.eval(row, run),
		}
	}
}

impl Call {
	fn eval(&self, row: &Row, run: &Run<'_>) -> Result<Value, ValueError> {
		let evaluated = self.args.iter().map(|arg| arg.eval(row, run));
		let values = run.memory.collect(self.args.len(), evaluated)?;
		let mut function_ctx = FunctionContext {
			fragment: self.fragment.clone(),
			identity: self.identity,
			runtime_context: &self.runtime_context,
			statement: run.statement,
			input_types: &self.input_types,
		};
		Ok(call_value(
			self.function.as_ref(),
			&mut function_ctx,
			&values,
			self.prepared.as_ref(),
			&self.declared,
		)
		.map_err(|error| error.with_context(self.fragment.clone(), false))?)
	}
}
