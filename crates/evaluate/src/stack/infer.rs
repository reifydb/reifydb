// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	expression::{
		Expression,
		binary::{
			AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression,
			GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression,
			LessThanExpression, MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression,
			XorExpression,
		},
		compound::{PrefixExpression, PrefixOperator, TupleExpression},
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
	internal_error,
};
use reifydb_rql::{
	instruction::{CompiledClosure, Instruction},
	nodes::{FunctionParameter, ScalarNode},
};
use reifydb_value::{
	error::{FunctionErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		value_type::{ValueType, field::FieldType},
	},
};

use crate::{
	error::{EvaluateError, typing_cycle_of},
	expression::{branch::BranchLayout, context::EvalContext},
	stack::{BodyTyper, Callable, Variable, strip_dollar_prefix, widen_integers},
	tree::{Layout, Tree},
};

const OPERATOR: &str = "udf_infer";
const VISITS_PER_INSTRUCTION: usize = 64;

#[derive(Clone, Debug, PartialEq)]
struct NamedType {
	name: String,
	field_type: FieldType,
}

#[derive(Clone)]
enum Typed {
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
struct State {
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

enum Step {
	Next(Vec<(usize, State)>),
	Result(NamedType),
}

struct Body<'b> {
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
		arguments: &[ValueType],
	) -> Result<ValueType, ValueError> {
		if callable.parameters.len() != arguments.len() {
			return Err(internal_error!(
				"{}: {} arguments for {} parameters",
				OPERATOR,
				arguments.len(),
				callable.parameters.len()
			));
		}
		let arguments: Vec<NamedType> =
			arguments.iter().map(|value_type| typed_field("value", value_type.clone())).collect();
		let captured = callable
			.captured
			.iter()
			.map(|(name, variable)| Ok((name.clone(), self.global(variable)?)))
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
		match field.field_type.value_type {
			Some(value_type) => Ok(value_type),
			None => Err(internal_error!(
				"{}: the body returns none on every path, so it has no type",
				OPERATOR
			)),
		}
	}

	fn call(&mut self, body: Body<'_>, arguments: Vec<NamedType>) -> Result<NamedType, ValueError> {
		if !body.name.is_empty() && self.active.contains(&body.name) {
			return Ok(untyped());
		}
		self.active.push(body.name.clone());
		let result = self.run(&body, arguments);
		self.active.pop();
		result
	}

	fn run(&mut self, body: &Body<'_>, arguments: Vec<NamedType>) -> Result<NamedType, ValueError> {
		let mut scope = body.captured.clone();
		for (parameter, argument) in body.parameters.iter().zip(arguments) {
			let name = strip_dollar_prefix(parameter.name.text()).to_string();
			let field = match &parameter.type_constraint {
				Some(constraint) => typed_field(&name, constraint.get_type()),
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

	fn step(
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
				let element = items.first().cloned().unwrap_or(ValueType::Any);
				state.stack
					.push(Typed::Column(typed_field("value", ValueType::List(Box::new(element)))));
			}
			Instruction::MakeRecord {
				fields,
			} => {
				let mut items = Vec::with_capacity(fields.len());
				for _ in 0..fields.len() {
					items.push(value_type_of(&state.pop()?)?);
				}
				items.reverse();
				let record = ValueType::Record(fields.iter().cloned().zip(items).collect());
				state.stack.push(Typed::Column(typed_field("value", record)));
			}
			Instruction::Cast(target) => {
				let field = column_of(&state.pop()?)?;
				state.stack.push(Typed::Column(typed_field(&field.name, target.clone())));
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
			}
			| Instruction::Continue {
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
			ScalarNode::Expression(_) => Typed::Column(first_user(&schema)?),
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
				) => self.global(variable)?,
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
			Some(variable) => self.global(variable),
			None => Err(EvaluateError::VariableNotFound {
				name: fragment.text().to_string(),
			}
			.into()),
		}
	}

	fn global(&self, variable: &Variable) -> Result<Typed, ValueError> {
		match variable {
			Variable::Scalar {
				field_type,
				..
			} => Ok(Typed::Column(NamedType {
				name: "value".to_string(),
				field_type: field_type.clone(),
			})),
			Variable::Rows {
				layout,
				..
			} => Ok(Typed::Frame(layout_columns(layout))),
			Variable::ForIterator {
				..
			} => Err(internal_error!("{}: a FOR iterator cannot be loaded as a value", OPERATOR)),
			Variable::Closure(_) => Err(internal_error!(
				"{}: a closure value from outside the body cannot be typed",
				OPERATOR
			)),
		}
	}

	fn call_named(
		&mut self,
		body: &Body<'_>,
		state: &State,
		name: &Fragment,
		arguments: Vec<Typed>,
		type_arguments: &[(usize, Fragment)],
	) -> Result<Typed, ValueError> {
		let func_name = name.text();
		if let Some((_, at)) = state.functions.iter().rev().find(|(key, _)| key == func_name)
			&& let Some(Instruction::DefineFunction(function)) = body.instructions.get(*at)
		{
			if let Some(declared) = &function.return_type {
				return Ok(Typed::Column(typed_field(func_name, declared.get_type())));
			}
			let arguments =
				self.callee_arguments(name, &function.parameters, &arguments, state, type_arguments)?;
			return self
				.call(
					Body {
						name: func_name.to_string(),
						parameters: &function.parameters,
						instructions: &function.body,
						captured: Vec::new(),
					},
					arguments,
				)
				.map(Typed::Column);
		}
		if let Some(Typed::Closure {
			def,
			captured,
		}) = state.get(strip_dollar_prefix(func_name)).cloned()
		{
			let arguments =
				self.callee_arguments(name, &def.parameters, &arguments, state, type_arguments)?;
			return self
				.call(
					Body {
						name: func_name.to_string(),
						parameters: &def.parameters,
						instructions: &def.body,
						captured,
					},
					arguments,
				)
				.map(Typed::Column);
		}
		if let Some(callable) = self.ctx.symbols.resolve_callable(func_name) {
			if let Some(declared) = &callable.return_type {
				return Ok(Typed::Column(typed_field(func_name, declared.get_type())));
			}
			let arguments =
				self.callee_arguments(name, &callable.parameters, &arguments, state, type_arguments)?;
			let captured = callable
				.captured
				.iter()
				.map(|(name, variable)| Ok((name.clone(), self.global(variable)?)))
				.collect::<Result<Vec<_>, ValueError>>()?;
			return self
				.call(
					Body {
						name: func_name.to_string(),
						parameters: &callable.parameters,
						instructions: &callable.body,
						captured,
					},
					arguments,
				)
				.map(Typed::Column);
		}
		if let Some(schema) = self.typer.procedure(name)? {
			return Ok(Typed::Frame(layout_columns(&schema)));
		}
		let mut operands = Vec::with_capacity(arguments.len());
		let mut args = Vec::with_capacity(arguments.len());
		for (index, argument) in arguments.iter().enumerate() {
			match type_arguments.iter().find(|(at, _)| *at == index) {
				Some((_, type_name)) => {
					args.push(Expression::Column(ColumnExpression(ColumnIdentifier {
						object: ColumnObject::Alias(Fragment::internal("vm")),
						name: type_name.clone(),
					})))
				}
				None => {
					let key = format!("arg{index}");
					args.push(*operand(&key));
					operands.push((key, column_of(argument)?));
				}
			}
		}
		let expression = Expression::Call(CallExpression {
			func: IdentExpression(name.clone()),
			args,
			fragment: name.clone(),
			full_fragment: name.clone(),
		});
		self.bound(expression, operands.iter().map(|(key, field)| (key.as_str(), field.clone())).collect())
			.map(Typed::Column)
	}

	fn variables(&self, state: &State) -> Result<Vec<(String, Variable)>, ValueError> {
		let mut variables = Vec::new();
		for scope in &state.scopes {
			for (name, typed) in scope {
				let variable =
					match typed {
						Typed::Column(field) => {
							let field_type = field.field_type.clone();
							let inner = field_type
								.value_type
								.as_ref()
								.map(|value_type| value_type.inner_type().clone())
								.unwrap_or(ValueType::Any);
							Variable::typed_scalar(Value::none_of(inner), field_type)
						}
						Typed::Frame(schema) => Variable::rows(
							Arc::new(RowLayout::overlay(schema.iter().map(|field| {
								(field.name.clone(), field.field_type.clone())
							}))?),
							Arc::new(Vec::new()),
						),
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

	fn callee_arguments(
		&self,
		name: &Fragment,
		parameters: &[FunctionParameter],
		arguments: &[Typed],
		state: &State,
		type_arguments: &[(usize, Fragment)],
	) -> Result<Vec<NamedType>, ValueError> {
		if parameters.len() != arguments.len() {
			return Err(TypeError::Function {
				kind: FunctionErrorKind::ArityMismatch {
					expected: parameters.len(),
					actual: arguments.len(),
				},
				message: format!(
					"function {} expects {} arguments, got {}",
					name.text(),
					parameters.len(),
					arguments.len()
				),
				fragment: name.clone(),
			}
			.into());
		}
		arguments
			.iter()
			.enumerate()
			.map(|(index, argument)| match type_arguments.iter().find(|(at, _)| *at == index) {
				Some((_, type_name)) => column_of(&self.lookup(
					state,
					strip_dollar_prefix(type_name.text()),
					type_name,
				)?),
				None => column_of(argument),
			})
			.collect()
	}

	fn binary(&self, state: &mut State, expression: Expression) -> Result<(), ValueError> {
		let right = column_of(&state.pop()?)?;
		let left = column_of(&state.pop()?)?;
		let field = self.bound(expression, vec![("left", left), ("right", right)])?;
		state.stack.push(Typed::Column(field));
		Ok(())
	}

	fn prefix(&self, state: &mut State, operator: PrefixOperator) -> Result<(), ValueError> {
		let value = column_of(&state.pop()?)?;
		let expression = Expression::Prefix(PrefixExpression {
			operator,
			expression: operand("value"),
			fragment: Fragment::internal(OPERATOR),
		});
		state.stack.push(Typed::Column(self.bound(expression, vec![("value", value)])?));
		Ok(())
	}

	fn bound(&self, expression: Expression, operands: Vec<(&str, NamedType)>) -> Result<NamedType, ValueError> {
		let layout = Layout::of_columns(
			operands.into_iter().map(|(name, field)| (name.to_string(), field.field_type)).collect(),
		);
		let tree = Tree::resolve(&expression, &layout, self.ctx)?;
		Ok(NamedType {
			name: tree.name().to_string(),
			field_type: tree.field_type()?,
		})
	}
}

enum Arith {
	Add,
	Sub,
	Mul,
	Div,
	Rem,
}

enum Compare {
	Eq,
	Ne,
	Lt,
	Le,
	Gt,
	Ge,
	And,
	Or,
	Xor,
}

fn arith(op: Arith) -> Expression {
	let (left, right, fragment) = (operand("left"), operand("right"), Fragment::internal(OPERATOR));
	match op {
		Arith::Add => Expression::Add(AddExpression {
			left,
			right,
			fragment,
		}),
		Arith::Sub => Expression::Sub(SubExpression {
			left,
			right,
			fragment,
		}),
		Arith::Mul => Expression::Mul(MulExpression {
			left,
			right,
			fragment,
		}),
		Arith::Div => Expression::Div(DivExpression {
			left,
			right,
			fragment,
		}),
		Arith::Rem => Expression::Rem(RemExpression {
			left,
			right,
			fragment,
		}),
	}
}

fn compare(op: Compare) -> Expression {
	let (left, right, fragment) = (operand("left"), operand("right"), Fragment::internal(OPERATOR));
	match op {
		Compare::Eq => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		Compare::Ne => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment,
		}),
		Compare::Lt => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		Compare::Le => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		Compare::Gt => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		Compare::Ge => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
		Compare::And => Expression::And(AndExpression {
			left,
			right,
			fragment,
		}),
		Compare::Or => Expression::Or(OrExpression {
			left,
			right,
			fragment,
		}),
		Compare::Xor => Expression::Xor(XorExpression {
			left,
			right,
			fragment,
		}),
	}
}

fn operand(name: &str) -> Box<Expression> {
	Box::new(Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("vm")),
		name: Fragment::internal(name),
	})))
}

fn untyped() -> NamedType {
	NamedType {
		name: "value".to_string(),
		field_type: FieldType::default(),
	}
}

fn typed_field(name: &str, value_type: ValueType) -> NamedType {
	NamedType {
		name: name.to_string(),
		field_type: FieldType::from(value_type),
	}
}

fn renamed(field: &NamedType, name: &str) -> NamedType {
	NamedType {
		name: name.to_string(),
		field_type: field.field_type.clone(),
	}
}

fn named(typed: Typed, name: &str) -> Typed {
	match typed {
		Typed::Column(field) => Typed::Column(renamed(&field, name)),
		other => other,
	}
}

fn constant(value: &Value) -> Result<Typed, ValueError> {
	let value_type = match value {
		Value::None {
			inner: ValueType::Any,
		} => return Ok(Typed::Column(untyped())),
		Value::None {
			inner,
		} => ValueType::Option(Box::new(bare_type(inner))),
		Value::Decimal(decimal) => ValueType::decimal(Precision::MAX, Scale::new(decimal.scale())),
		Value::Any(inner) if matches!(**inner, Value::None { .. }) => {
			ValueType::Option(Box::new(ValueType::Any))
		}
		Value::Type(_) | Value::Any(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_) => ValueType::Any,
		other => other.get_type(),
	};
	Ok(Typed::Column(typed_field("value", value_type)))
}

fn bare_type(value_type: &ValueType) -> ValueType {
	match value_type {
		ValueType::Option(inner) => bare_type(inner),
		other => other.clone(),
	}
}

fn layout_columns(layout: &RowLayout) -> Vec<NamedType> {
	layout.columns()
		.iter()
		.map(|column| NamedType {
			name: column.name.clone(),
			field_type: column.field_type.clone(),
		})
		.collect()
}

fn is_system(field: &NamedType) -> bool {
	field.name.starts_with('#')
}

fn first_user(schema: &[NamedType]) -> Result<NamedType, ValueError> {
	schema.iter()
		.find(|field| !is_system(field))
		.cloned()
		.ok_or_else(|| internal_error!("{}: a value with no user column", OPERATOR))
}

fn column_of(typed: &Typed) -> Result<NamedType, ValueError> {
	match typed {
		Typed::Column(field) => Ok(field.clone()),
		Typed::Frame(schema) => first_user(schema),
		Typed::Closure {
			..
		} => Ok(untyped()),
		Typed::Iterator(_) => Err(internal_error!("{}: a FOR iterator cannot be used as a value", OPERATOR)),
	}
}

fn is_record_list(field: &NamedType) -> Result<bool, ValueError> {
	Ok(matches!(
		field.field_type.value_type.as_ref().map(|value_type| value_type.inner_type().clone()),
		Some(ValueType::List(element)) if matches!(element.inner_type(), ValueType::Record(_))
	))
}

fn value_type_of(typed: &Typed) -> Result<ValueType, ValueError> {
	let field = column_of(typed)?;
	Ok(field.field_type.value_type.map(|value_type| value_type.inner_type().clone()).unwrap_or(ValueType::Any))
}

fn field_of(typed: &Typed, variable: &str, name: &str) -> Result<NamedType, ValueError> {
	let found = match typed {
		Typed::Frame(schema) => schema.iter().find(|field| !is_system(field) && field.name == name).cloned(),
		Typed::Column(field) if field.name == name => Some(field.clone()),
		Typed::Column(field) => {
			match field.field_type.value_type.as_ref().map(|value_type| value_type.inner_type().clone()) {
				Some(ValueType::Record(fields)) => fields
					.iter()
					.find(|(key, _)| key == name)
					.map(|(_, value_type)| typed_field(name, value_type.clone())),
				_ => None,
			}
		}
		_ => None,
	};
	found.ok_or_else(|| internal_error!("{}: field {} of {} cannot be typed at compile", OPERATOR, name, variable))
}

fn element_of(typed: &Typed) -> Result<Typed, ValueError> {
	match typed {
		Typed::Column(field) => {
			match field.field_type.value_type.as_ref().map(|value_type| value_type.inner_type().clone()) {
				Some(ValueType::List(element)) => Ok(Typed::Column(typed_field(&field.name, *element))),
				_ => Ok(Typed::Column(field.clone())),
			}
		}
		Typed::Frame(schema) => {
			let user: Vec<&NamedType> = schema.iter().filter(|field| !is_system(field)).collect();
			match user.as_slice() {
				[field] => Ok(Typed::Column((*field).clone())),
				_ => Ok(Typed::Frame(schema.clone())),
			}
		}
		Typed::Iterator(element) => Ok(element.as_ref().clone()),
		Typed::Closure {
			..
		} => Err(internal_error!("{}: FOR expects columns, got a closure", OPERATOR)),
	}
}

fn end_of(state: &State) -> Result<NamedType, ValueError> {
	match state.emitted.as_ref().or(state.stack.last()) {
		Some(typed) => column_of(typed),
		None => Ok(untyped()),
	}
}

fn across_loop_passes(ends: Vec<(usize, usize, NamedType)>) -> Result<Vec<NamedType>, ValueError> {
	let mut exits: Vec<usize> = Vec::new();
	for (pc, _, _) in &ends {
		if !exits.contains(pc) {
			exits.push(*pc);
		}
	}
	let mut results = Vec::new();
	for exit in exits {
		let group: Vec<&(usize, usize, NamedType)> = ends.iter().filter(|(pc, _, _)| *pc == exit).collect();
		let fields: Vec<NamedType> = group.iter().map(|(_, _, field)| field.clone()).collect();
		let mut passes: Vec<usize> = group.iter().map(|(_, passes, _)| *passes).collect();
		passes.sort_unstable();
		passes.dedup();
		let arms_agree = passes.iter().all(|count| {
			let mut types = group.iter().filter(|(_, passes, _)| passes == count).map(|(_, _, field)| {
				field.field_type.value_type.as_ref().map(|value_type| value_type.inner_type().clone())
			});
			types.next().is_none_or(|first| types.all(|other| other == first))
		});
		match passes.len() > 1 && arms_agree {
			true => match widened(&fields)? {
				Some(field) => results.push(field),
				None => results.extend(fields),
			},
			false => results.extend(fields),
		}
	}
	Ok(results)
}

fn widened(results: &[NamedType]) -> Result<Option<NamedType>, ValueError> {
	let mut wider: Option<ValueType> = None;
	for field in results {
		let Some(value_type) = field.field_type.value_type.clone() else {
			continue;
		};
		wider = match wider {
			None => Some(value_type),
			Some(current) => match widen_integers(&current, &value_type) {
				Some(next) => Some(next),
				None => return Ok(None),
			},
		};
	}
	Ok(wider.map(|value_type| typed_field("value", value_type)))
}

fn join(results: Vec<NamedType>, fragment: &Fragment) -> Result<NamedType, ValueError> {
	let mut layout: Option<BranchLayout> = None;
	let mut typed: Option<NamedType> = None;
	let mut optional = false;
	for field in &results {
		let value_type = field.field_type.value_type.clone();
		let fits_any = value_type.is_none();
		optional |= value_type.as_ref().is_some_and(ValueType::is_option);
		let value_type = value_type.unwrap_or(ValueType::Any);
		if !fits_any && typed.is_none() {
			typed = Some(field.clone());
		}
		let column = [(fragment.text(), value_type, fits_any)];
		match layout.as_mut() {
			Some(layout) => layout.admit(column, fragment)?,
			None => layout = Some(BranchLayout::new(column)),
		}
	}
	match (typed, layout) {
		(Some(_), Some(layout)) => match layout.types().first() {
			Some(value_type) if optional => {
				Ok(typed_field("value", ValueType::Option(Box::new(value_type.clone()))))
			}
			Some(value_type) => Ok(typed_field("value", value_type.clone())),
			None => Err(internal_error!("{}: the joined result has no column", OPERATOR)),
		},
		_ => Ok(untyped()),
	}
}

#[cfg(test)]
mod tests;
