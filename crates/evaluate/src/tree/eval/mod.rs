// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod arith;
mod compare;

use arrow_array::ArrayRef;
use arrow_schema::FieldRef;
use reifydb_codec::row::view::Row;
use reifydb_core::{
	internal_error,
	value::column::{
		arith::{
			ArithOp, add::add_columns, context::ArithContext, div::div_columns, mul::mul_columns,
			rem::rem_columns, sub::sub_columns,
		},
		cast::{cast_scalar, convert::TargetConvert},
	},
};
use reifydb_routine_abi::{context::FunctionContext, value_call::call_value};
use reifydb_runtime::context::statement::StatementContext;
use reifydb_value::{
	error::{BinaryOp, LogicalOp, RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	reifydb_assertions,
	value::{Value, value_type::ValueType},
};

use crate::{
	expression::{
		compare::{GreaterThanEqual, LessThanEqual, cast_to, compare_columns},
		compile::{
			combine_bool_columns, enforce_value_constraint, is_truthy, list_contains_element,
			wrap_cast_error,
		},
		logic::execute_logical_op,
		prefix::prefix_apply,
	},
	tree::{
		Call, Compare, Kind, Logic, Members, Node, Tree,
		cell::{Shape, cell, target_value, value_at},
		eval::{
			arith::{compare_whole, prefix_value},
			compare::{compare_error, compare_kernel, compare_texts, compare_values, member_of},
		},
	},
};

impl Tree {
	pub fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		self.root.eval(row, statement)
	}
}

pub(crate) fn arith_kernel(
	op: ArithOp,
	arith: &ArithContext,
	left: &(FieldRef, ArrayRef),
	right: &(FieldRef, ArrayRef),
	fragment: &Fragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	let fragment = || fragment.clone();
	match op {
		ArithOp::Add => add_columns(arith, left, right, fragment),
		ArithOp::Sub => sub_columns(arith, left, right, fragment),
		ArithOp::Mul => mul_columns(arith, left, right, fragment),
		ArithOp::Div => div_columns(arith, left, right, fragment),
		ArithOp::Rem => rem_columns(arith, left, right, fragment),
	}
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
pub(crate) fn assert_declared(what: &str, fragment: &Fragment, answered: &FieldRef, declared: &FieldRef) {
	reifydb_assertions! {
		let answered = reifydb_value::value::value_type::field::from_field(answered)
			.expect("an expression field always carries a parsable type")
			.value_type;
		assert_declared_type(what, fragment, answered.as_ref(), declared);
	}
}

pub(crate) fn assert_declared_type(
	what: &str,
	fragment: &Fragment,
	answered: Option<&ValueType>,
	declared: &FieldRef,
) {
	reifydb_assertions! {
		let answered = answered.map(|value_type| value_type.inner_type().clone());
		let declared_type = reifydb_value::value::value_type::field::from_field(declared)
			.expect("an expression field always carries a parsable type")
			.value_type
			.map(|value_type| value_type.inner_type().clone());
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
		Value::Enum(value) => Some(value.variant.to_lowercase()),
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
	pub(crate) fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		Ok(match (&self.shape, self.compute(row, statement)?) {
			(
				_,
				Value::None {
					..
				},
			) => self.none.clone(),
			(Shape::Any(_), Value::Any(value)) => Value::Any(value),
			(Shape::Any(_), value) => Value::Any(Box::new(value)),
			(_, value) => value,
		})
	}

	fn column(&self, row: &Row, statement: &StatementContext) -> Result<(FieldRef, ArrayRef), ValueError> {
		cell(&self.shape, &self.field, self.eval(row, statement)?)
	}

	fn bool_none(&self) -> Value {
		Value::None {
			inner: ValueType::Bool,
		}
	}

	fn compute(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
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
				let left_value = left.eval(row, statement)?;
				let right_value = right.eval(row, statement)?;
				let direct = how.eval(
					arith,
					*op,
					(&left_value, &left.shape),
					(&right_value, &right.shape),
					fragment,
				)?;
				if let Some(value) = direct {
					return Ok(value);
				}
				let column = arith_kernel(
					*op,
					arith,
					&cell(&left.shape, &left.field, left_value)?,
					&cell(&right.shape, &right.field, right_value)?,
					fragment,
				)?;
				assert_declared("arithmetic", fragment, &column.0, &self.field);
				value_at(&column)
			}
			Kind::Prefix {
				operator,
				inner,
				fragment,
			} => {
				let value = inner.eval(row, statement)?;
				if let Some(value) = prefix_value(operator, &value, &inner.shape, fragment)? {
					return Ok(value);
				}
				let column =
					prefix_apply(&cell(&inner.shape, &inner.field, value)?, operator, fragment)?;
				assert_declared("prefix", fragment, &column.0, &self.field);
				value_at(&column)
			}
			Kind::Not(inner) => Ok(match truth(&inner.eval(row, statement)?)? {
				Some(value) => Value::Bool(!value),
				None => self.bool_none(),
			}),
			Kind::Logic {
				op,
				left,
				right,
			} => {
				let decides = matches!(op, Logic::Or);
				let left = truth(&left.eval(row, statement)?)?;
				if left == Some(decides) {
					return Ok(Value::Bool(decides));
				}
				let right = truth(&right.eval(row, statement)?)?;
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
				let left = truth(&left.eval(row, statement)?)?;
				let right = truth(&right.eval(row, statement)?)?;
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
				fragment,
			} => {
				let left_value = left.eval(row, statement)?;
				let right_value = right.eval(row, statement)?;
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
					Compare::Kernel => {
						let whole = compare_whole(
							op,
							(&left_value, &left.shape),
							(&right_value, &right.shape),
						)?;
						match whole {
							Some(answer) => Ok(Value::Bool(answer)),
							None => value_at(&compare_kernel(
								op,
								&cell(&left.shape, &left.field, left_value)?,
								&cell(&right.shape, &right.field, right_value)?,
								fragment,
							)?),
						}
					}
				}
			}
			Kind::Between {
				value,
				lower,
				upper,
				fragment,
			} => {
				let value = value.column(row, statement)?;
				let lower = lower.column(row, statement)?;
				let upper = upper.column(row, statement)?;
				let ge = compare_columns::<GreaterThanEqual>(
					&value,
					&lower,
					fragment.clone(),
					compare_error(BinaryOp::Between),
				)?;
				let le = compare_columns::<LessThanEqual>(
					&value,
					&upper,
					fragment.clone(),
					compare_error(BinaryOp::Between),
				)?;
				value_at(&execute_logical_op(&ge, &le, fragment, LogicalOp::And)?)
			}
			Kind::Cast {
				inner,
				to,
				constraint,
				target,
				fragment,
			} => {
				let value = inner.eval(row, statement)?;
				let casted = match !is_none(&value) && inner.shape.value_type() == Some(to.inner_type()) {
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
				assert_declared_type("cast", fragment, Some(to), &self.field);
				Ok(casted)
			}
			Kind::Widen {
				inner,
				target,
			} => {
				let column = inner.column(row, statement)?;
				let array = cast_to(&column, target)?;
				value_at(&(self.field.clone(), array))
			}
			Kind::If {
				arms,
				otherwise,
			} => {
				for (condition, branch) in arms {
					if is_truthy(&condition.eval(row, statement)?) {
						return branch.eval(row, statement);
					}
				}
				match otherwise {
					Some(branch) => branch.eval(row, statement),
					None => Ok(self.none.clone()),
				}
			}
			Kind::AnyOf {
				tests,
				negated,
			} => {
				let mut found = Some(false);
				for test in tests {
					match truth(&test.eval(row, statement)?)? {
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
					Members::EnumText(items) => enum_text(&value.eval(row, statement)?)
						.map(|text| items.contains(&text)),
					Members::Target {
						target,
						items,
					} => {
						let evaluated = value.eval(row, statement)?;
						match is_none(&evaluated) {
							true => None,
							false => {
								let column =
									cell(&value.shape, &value.field, evaluated)?;
								let array = match target {
									Some(target) => cast_to(&column, target)?,
									None => column.1,
								};
								member_of(&array, items)?
							}
						}
					}
					Members::Values {
						target,
						items,
						has_none: item_none,
					} => {
						let evaluated = value.eval(row, statement)?;
						match is_none(&evaluated) {
							true => None,
							false => {
								let column =
									cell(&value.shape, &value.field, evaluated)?;
								let key = target_value(&column, target)?;
								match (is_none(&key), items.contains(&key)) {
									(true, _) => None,
									(false, true) => Some(true),
									(false, false) => (!item_none).then_some(false),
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
				fragment,
			} => {
				let value = value.column(row, statement)?;
				let mut result =
					list_contains_element(&value, &items[0].column(row, statement)?, fragment)?;
				for item in &items[1..] {
					let next =
						list_contains_element(&value, &item.column(row, statement)?, fragment)?;
					result = combine_bool_columns(result, next, fragment.clone(), |l, r| l && r)?;
				}
				value_at(&result)
			}
			Kind::Construct {
				shape,
				items,
			} => {
				let mut values = Vec::with_capacity(items.len());
				for item in items {
					values.push(item.eval(row, statement)?);
				}
				Ok(shape.value(values))
			}
			Kind::Projection(columns) => {
				for column in columns {
					column.eval(row, statement)?;
				}
				Err(expected_single_column(columns.len()))
			}
			Kind::FieldAccess {
				object,
				field,
			} => {
				object.eval(row, statement)?;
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
			Kind::Call(call) => call.eval(row, statement),
		}
	}
}

impl Call {
	fn eval(&self, row: &Row, statement: &StatementContext) -> Result<Value, ValueError> {
		let mut values = Vec::with_capacity(self.args.len());
		for arg in &self.args {
			values.push(arg.eval(row, statement)?);
		}
		let mut function_ctx = FunctionContext {
			fragment: self.fragment.clone(),
			identity: self.identity,
			runtime_context: &self.runtime_context,
			statement,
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
