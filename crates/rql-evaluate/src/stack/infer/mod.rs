// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::internal_error;
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::{
	instruction::{CompiledClosure, Instruction},
	nodes::{FunctionParameter, ScalarNode},
};
use reifydb_value::{
	error::{RuntimeErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};

use crate::{
	error::{EvaluateError, typing_cycle_of},
	expression::context::EvalContext,
	stack::{
		BodyTyper, Callable, Variable,
		infer::types::{
			across_loop_passes, constraint_field, end_of, first_user, is_record_list, join, layout_columns,
			renamed, spec_field, widened,
		},
		is_untyped_scalar, strip_dollar_prefix,
	},
	tree::{Layout, Tree},
};

mod call;
mod expression;
mod step;
mod types;

const OPERATOR: &str = "udf_infer";
const VISITS_PER_INSTRUCTION: usize = 64;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NamedType {
	name: String,
	field_type: FieldType,
	untyped: bool,
	pending: bool,
}

#[derive(Clone)]
pub(crate) enum Typed {
	Column(NamedType),
	Frame(Vec<NamedType>),
	Closure {
		def: Arc<CompiledClosure>,
		captured: Vec<(String, Typed)>,
	},
	Iterator(Box<Typed>),
}

impl PartialEq for Typed {
	fn eq(&self, other: &Self) -> bool {
		match (self, other) {
			(Typed::Column(left), Typed::Column(right)) => left == right,
			(Typed::Frame(left), Typed::Frame(right)) => left == right,
			(
				Typed::Closure {
					def: left,
					captured: left_captured,
				},
				Typed::Closure {
					def: right,
					captured: right_captured,
				},
			) => Arc::ptr_eq(left, right) && left_captured == right_captured,
			(Typed::Iterator(left), Typed::Iterator(right)) => left == right,
			_ => false,
		}
	}
}

#[derive(Clone, PartialEq)]
pub(crate) struct State {
	stack: Vec<Typed>,
	scopes: Vec<Vec<(String, Typed)>>,
	functions: Vec<(String, usize)>,
	emitted: Option<Typed>,
}

impl State {
	fn pop(&mut self) -> Result<Typed, ValueError> {
		self.stack.pop().ok_or_else(|| internal_error!("{}: the stack is empty", OPERATOR))
	}

	fn get(&self, name: &str) -> Option<&Typed> {
		self.scopes
			.iter()
			.rev()
			.find_map(|scope| scope.iter().rev().find(|(key, _)| key == name).map(|(_, typed)| typed))
	}

	fn declare(&mut self, name: String, typed: Typed) {
		if let Some(scope) = self.scopes.last_mut() {
			scope.retain(|(key, _)| *key != name);
			scope.push((name, typed));
		}
	}

	fn exit_scope_keeping_new_names(&mut self) {
		if self.scopes.len() <= 1 {
			return;
		}
		for (name, typed) in self.scopes.pop().unwrap_or_default() {
			if !matches!(typed, Typed::Iterator(_)) && self.get(&name).is_none() {
				self.declare(name, typed);
			}
		}
	}

	fn reassign(&mut self, name: &str, typed: Typed) -> bool {
		for scope in self.scopes.iter_mut().rev() {
			if let Some(slot) = scope.iter_mut().find(|(key, _)| key == name) {
				slot.1 = typed;
				return true;
			}
		}
		false
	}
}

pub(crate) enum Step {
	Next(Vec<(usize, State)>),
	Result(NamedType),
}

pub(crate) struct Body<'b> {
	name: String,
	parameters: &'b [FunctionParameter],
	instructions: &'b [Instruction],
	captured: Vec<(String, Typed)>,
}

pub(crate) struct Infer<'c, 'a> {
	ctx: &'c EvalContext<'a>,
	typer: &'c mut dyn BodyTyper,
	active: Vec<String>,
	closures: HashMap<(usize, usize), Arc<CompiledClosure>>,
}

impl<'c, 'a> Infer<'c, 'a> {
	pub(crate) fn new(ctx: &'c EvalContext<'a>, typer: &'c mut dyn BodyTyper) -> Self {
		Self {
			ctx,
			typer,
			active: Vec::new(),
			closures: HashMap::new(),
		}
	}

	pub(crate) fn return_type(
		&mut self,
		callable: &Callable,
		arguments: &[TypeSpec],
	) -> Result<TypeSpec, ValueError> {
		if callable.parameters.len() != arguments.len() {
			return Err(internal_error!(
				"{}: {} arguments for {} parameters",
				OPERATOR,
				arguments.len(),
				callable.parameters.len()
			));
		}
		let arguments: Vec<NamedType> =
			arguments.iter().map(|argument| spec_field("value", argument.clone())).collect();
		let captured = callable
			.captured
			.iter()
			.map(|(name, variable)| Ok((name.clone(), self.global(name, variable)?)))
			.collect::<Result<Vec<_>, ValueError>>()?;
		let field = self.call(
			Body {
				name: String::new(),
				parameters: &callable.parameters,
				instructions: &callable.body,
				captured,
			},
			arguments,
		)?;
		match field.untyped {
			false => Ok(TypeSpec {
				value_type: field.field_type.value_type,
				optional: field.field_type.optional,
			}),
			true => Err(self.typer.untyped_result()),
		}
	}

	fn run(&mut self, body: &Body<'_>, arguments: Vec<NamedType>) -> Result<NamedType, ValueError> {
		let mut scope = body.captured.clone();
		for (parameter, argument) in body.parameters.iter().zip(arguments) {
			let name = strip_dollar_prefix(parameter.name.text()).to_string();
			let field = match &parameter.type_constraint {
				Some(constraint) => constraint_field(&name, constraint),
				None => renamed(&argument, &name),
			};
			scope.push((name, Typed::Column(field)));
		}
		let start = State {
			stack: Vec::new(),
			scopes: vec![scope],
			functions: Vec::new(),
			emitted: None,
		};
		let mut pending = vec![(0usize, start, 0usize)];
		let mut seen: HashMap<usize, Vec<State>> = HashMap::new();
		let mut ends = Vec::new();
		let mut cycle = None;
		while let Some((pc, state, passes)) = pending.pop() {
			let Some(instruction) = body.instructions.get(pc) else {
				ends.push((pc, passes, end_of(&state)?));
				continue;
			};
			let visits = seen.entry(pc).or_default();
			if visits.contains(&state) {
				continue;
			}
			if visits.len() >= VISITS_PER_INSTRUCTION {
				return Err(internal_error!(
					"{}: the types at instruction {} never settle",
					OPERATOR,
					pc
				));
			}
			visits.push(state.clone());
			match self.step(body, pc, instruction, state) {
				Ok(Step::Next(next)) => pending.extend(next
					.into_iter()
					.map(|(next, state)| (next, state, passes + usize::from(next <= pc)))),
				Ok(Step::Result(field)) => ends.push((pc, passes, field)),
				Err(error) if typing_cycle_of(&error).is_some() => cycle = Some(error),
				Err(error) => return Err(error),
			}
		}
		let results = across_loop_passes(ends)?;
		if results.is_empty()
			&& let Some(cycle) = cycle
		{
			return Err(cycle);
		}
		let subject = match body.name.is_empty() {
			true => self.typer.subject(),
			false => Fragment::internal(&body.name),
		};
		if body.name.is_empty()
			&& self.typer.widens_integers()
			&& let Some(widened) = widened(&results)?
		{
			return Ok(widened);
		}
		join(results, &subject)
	}

	fn scalar(&mut self, state: &State, node: &ScalarNode) -> Result<Typed, ValueError> {
		if let ScalarNode::Variable(variable) = node
			&& let Some(field) = self.scalar_variable(state, variable.variable_expr.name())?
			&& !is_record_list(&field)?
		{
			return Ok(Typed::Column(field));
		}
		let variables = self.variables(state)?;
		let schema = layout_columns(&self.typer.query(&node.clone().into_query_plan(), &variables)?);
		Ok(match node {
			ScalarNode::Expression(_) => {
				let field = first_user(&schema)?;
				match field.field_type.is_optional_any() {
					true => Typed::Column(NamedType {
						untyped: true,
						..field
					}),
					false => Typed::Column(field),
				}
			}
			ScalarNode::Variable(_) => Typed::Frame(schema),
		})
	}

	fn scalar_variable(&self, state: &State, name: &str) -> Result<Option<NamedType>, ValueError> {
		let typed = match state.get(name) {
			Some(typed) => typed.clone(),
			None => match self.ctx.symbols.get(name) {
				Some(
					variable @ Variable::Scalar {
						..
					},
				) => self.global(name, variable)?,
				_ => return Ok(None),
			},
		};
		Ok(match typed {
			Typed::Column(field) => Some(field),
			_ => None,
		})
	}

	fn lookup(&self, state: &State, name: &str, fragment: &Fragment) -> Result<Typed, ValueError> {
		if let Some(typed) = state.get(name) {
			return Ok(typed.clone());
		}
		match self.ctx.symbols.get(name) {
			Some(variable) => self.global(name, variable),
			None => Err(EvaluateError::VariableNotFound {
				name: fragment.text().to_string(),
			}
			.into()),
		}
	}

	fn global(&self, name: &str, variable: &Variable) -> Result<Typed, ValueError> {
		match variable {
			Variable::Scalar {
				value,
				field_type,
			} => Ok(Typed::Column(NamedType {
				name: "value".to_string(),
				field_type: field_type.clone(),
				untyped: is_untyped_scalar(value, field_type),
				pending: false,
			})),
			Variable::Rows {
				layout,
				..
			} => Ok(Typed::Frame(layout_columns(layout))),
			Variable::ForIterator {
				..
			} => Err(internal_error!("{}: a FOR iterator cannot be loaded as a value", OPERATOR)),
			Variable::Closure(_) => Err(TypeError::Runtime {
				kind: RuntimeErrorKind::VariableIsClosure {
					fragment: Fragment::internal(name),
				},
				message: format!("Variable '{}' holds a closure and cannot be used as a value", name),
			}
			.into()),
		}
	}

	fn variables(&self, state: &State) -> Result<Vec<(String, Variable)>, ValueError> {
		let mut variables = Vec::new();
		for scope in &state.scopes {
			for (name, typed) in scope {
				let variable = match typed {
					Typed::Column(field) => {
						let field_type = field.field_type.clone();
						Variable::typed_scalar(sample_of(&field_type.value_type), field_type)
					}
					Typed::Frame(schema) => {
						Variable::rows(
							Arc::new(RowLayout::overlay(schema.iter().map(|field| {
								(field.name.clone(), field.field_type.clone())
							}))?),
							Arc::new(Vec::new()),
						)
					}
					Typed::Closure {
						..
					}
					| Typed::Iterator(_) => continue,
				};
				variables.retain(|(key, _): &(String, Variable)| key != name);
				variables.push((name.clone(), variable));
			}
		}
		Ok(variables)
	}

	fn bound(&self, expression: Expression, operands: Vec<(&str, NamedType)>) -> Result<NamedType, ValueError> {
		let layout = Layout::of_operands(
			operands.into_iter()
				.map(|(name, field)| (name.to_string(), field.field_type, field.untyped))
				.collect(),
		);
		let tree = Tree::resolve(&expression, &layout, self.ctx)?;
		Ok(NamedType {
			name: tree.name().to_string(),
			field_type: tree.field_type()?,
			untyped: tree.is_untyped(),
			pending: false,
		})
	}
}

fn sample_of(value_type: &ValueType) -> Value {
	match value_type {
		ValueType::List(element) => {
			let element = element.spec();
			Value::list(vec![Value::none_of(element.value_type.clone())], element.clone())
		}
		other => Value::none_of(other.clone()),
	}
}

#[cfg(test)]
mod tests;
