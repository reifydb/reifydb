// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	expression::{
		Expression,
		binary::{
			AddExpression, AndExpression, BetweenExpression, DivExpression, EqExpression,
			GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression,
			LessThanExpression, MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression,
			XorExpression,
		},
		compound::{ElseIfExpression, IfExpression, PrefixExpression, PrefixOperator, TupleExpression},
		constant::{CastExpression, ConstantExpression, TypeExpression},
		reference::{CallExpression, ColumnExpression, IdentExpression},
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};
use reifydb_evaluate::stack::{Callable, strip_dollar_prefix};
use reifydb_rql::{instruction::Instruction, nodes::ScalarNode};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{Value, value_type::ValueType},
};

use crate::vm::volcano::{branch_count::BranchCount, query::QueryContext};

#[derive(Clone)]
struct Path {
	stack: Vec<Expression>,
	scopes: Vec<Vec<(String, Expression)>>,
}

enum End {
	Returned(Expression),
	Reached(Path),
}

pub(crate) struct Inliner<'c, 'r, 'tx> {
	context: &'c QueryContext,
	rx: &'r mut Transaction<'tx>,
	fragment: Fragment,
	active: Vec<String>,
	branches: BranchCount,
}

impl<'c, 'r, 'tx> Inliner<'c, 'r, 'tx> {
	pub(crate) fn new(context: &'c QueryContext, rx: &'r mut Transaction<'tx>, fragment: &Fragment) -> Self {
		Self {
			context,
			rx,
			fragment: fragment.clone(),
			active: Vec::new(),
			branches: BranchCount::ZERO,
		}
	}

	pub(crate) fn body(&mut self, name: &str, callable: &Callable) -> Result<Option<Expression>, ValueError> {
		if !callable.captured.is_empty() {
			return Ok(None);
		}
		let parameters = callable
			.parameters
			.iter()
			.map(|parameter| {
				let name = strip_dollar_prefix(parameter.name.text()).to_string();
				let column = parameter_column(&name);
				(name, column)
			})
			.collect();
		self.nested(name, callable, parameters)
	}

	pub(crate) fn spliced(
		&mut self,
		name: &str,
		callable: &Callable,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		if !callable.captured.is_empty() {
			return Ok(None);
		}
		let parameters = callable
			.parameters
			.iter()
			.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
			.zip(arguments)
			.collect();
		self.nested(name, callable, parameters)
	}

	fn nested(
		&mut self,
		name: &str,
		callable: &Callable,
		parameters: Vec<(String, Expression)>,
	) -> Result<Option<Expression>, ValueError> {
		if self.active.iter().any(|active| active == name) {
			return Ok(None);
		}
		self.active.push(name.to_string());
		let start = Path {
			stack: Vec::new(),
			scopes: vec![parameters],
		};
		let end = self.walk(&callable.body, 0, None, start);
		self.active.pop();
		Ok(match end? {
			Some(End::Returned(expression)) => Some(expression),
			_ => None,
		})
	}

	fn walk(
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

	fn call(
		&mut self,
		path: &Path,
		name: &Fragment,
		arguments: Vec<Expression>,
	) -> Result<Option<Expression>, ValueError> {
		let text = name.text();
		if lookup(path, strip_dollar_prefix(text)).is_some() {
			return Ok(None);
		}
		if let Some(callable) = self.context.symbols.resolve_callable(text) {
			if !callable.captured.is_empty()
				|| callable.return_type.is_some()
				|| callable.parameters.len() != arguments.len()
				|| callable.parameters.iter().any(|parameter| parameter.type_constraint.is_some())
			{
				return Ok(None);
			}
			let parameters = callable
				.parameters
				.iter()
				.map(|parameter| strip_dollar_prefix(parameter.name.text()).to_string())
				.zip(arguments)
				.collect();
			return self.nested(text, &callable, parameters);
		}
		if !self.is_scalar_function(text)? {
			return Ok(None);
		}
		Ok(Some(Expression::Call(CallExpression {
			func: IdentExpression(name.clone()),
			args: arguments,
			fragment: name.clone(),
			full_fragment: name.clone(),
		})))
	}

	fn scalar(&mut self, path: &Path, node: &ScalarNode) -> Result<Option<Expression>, ValueError> {
		match node {
			ScalarNode::Variable(variable) => Ok(lookup(path, variable.variable_expr.name())),
			ScalarNode::Expression(alias) => self.substitute(path, &alias.expression),
		}
	}

	fn substitute(&mut self, path: &Path, expression: &Expression) -> Result<Option<Expression>, ValueError> {
		Ok(Some(match expression {
			Expression::Variable(variable) => match lookup(path, variable.name()) {
				Some(bound) => bound,
				None => return Ok(None),
			},
			Expression::Constant(constant) => Expression::Constant(constant.clone()),
			Expression::Alias(alias) => return self.substitute(path, &alias.expression),
			Expression::Add(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Add(AddExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Sub(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Sub(SubExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Mul(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Mul(MulExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Div(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Div(DivExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Rem(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Rem(RemExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Equal(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Equal(EqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::NotEqual(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::NotEqual(NotEqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::LessThan(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::LessThan(LessThanExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::LessThanEqual(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::LessThanEqual(LessThanEqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::GreaterThan(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::GreaterThan(GreaterThanExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::GreaterThanEqual(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::GreaterThanEqual(GreaterThanEqExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::And(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::And(AndExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Or(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Or(OrExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Xor(e) => {
				let Some((left, right)) = self.pair(path, &e.left, &e.right)? else {
					return Ok(None);
				};
				Expression::Xor(XorExpression {
					left,
					right,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Prefix(e) => {
				let Some(inner) = self.substitute(path, &e.expression)? else {
					return Ok(None);
				};
				Expression::Prefix(PrefixExpression {
					operator: e.operator.clone(),
					expression: Box::new(inner),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Cast(e) => {
				let Some(inner) = self.substitute(path, &e.expression)? else {
					return Ok(None);
				};
				Expression::Cast(CastExpression {
					expression: Box::new(inner),
					to: e.to.clone(),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Between(e) => {
				let (Some(value), Some((lower, upper))) =
					(self.substitute(path, &e.value)?, self.pair(path, &e.lower, &e.upper)?)
				else {
					return Ok(None);
				};
				Expression::Between(BetweenExpression {
					value: Box::new(value),
					lower,
					upper,
					fragment: e.fragment.clone(),
				})
			}
			Expression::In(e) => {
				let Some((value, list)) = self.pair(path, &e.value, &e.list)? else {
					return Ok(None);
				};
				Expression::In(InExpression {
					value,
					list,
					negated: e.negated,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Tuple(e) => {
				let Some(expressions) = self.all(path, &e.expressions)? else {
					return Ok(None);
				};
				Expression::Tuple(TupleExpression {
					expressions,
					fragment: e.fragment.clone(),
				})
			}
			Expression::If(e) => {
				let Some((condition, then_expr)) = self.pair(path, &e.condition, &e.then_expr)? else {
					return Ok(None);
				};
				let mut else_ifs = Vec::with_capacity(e.else_ifs.len());
				for else_if in &e.else_ifs {
					let Some((condition, then_expr)) =
						self.pair(path, &else_if.condition, &else_if.then_expr)?
					else {
						return Ok(None);
					};
					else_ifs.push(ElseIfExpression {
						condition,
						then_expr,
						fragment: else_if.fragment.clone(),
					});
				}
				let else_expr = match &e.else_expr {
					Some(otherwise) => match self.substitute(path, otherwise)? {
						Some(otherwise) => Some(Box::new(otherwise)),
						None => return Ok(None),
					},
					None => None,
				};
				Expression::If(IfExpression {
					condition,
					then_expr,
					else_ifs,
					else_expr,
					fragment: e.fragment.clone(),
				})
			}
			Expression::Call(call) => {
				let Some(arguments) = self.all(path, &call.args)? else {
					return Ok(None);
				};
				return self.call(path, &call.func.0, arguments);
			}
			_ => return Ok(None),
		}))
	}

	fn pair(
		&mut self,
		path: &Path,
		left: &Expression,
		right: &Expression,
	) -> Result<Option<(Box<Expression>, Box<Expression>)>, ValueError> {
		match (self.substitute(path, left)?, self.substitute(path, right)?) {
			(Some(left), Some(right)) => Ok(Some((Box::new(left), Box::new(right)))),
			_ => Ok(None),
		}
	}

	fn all(&mut self, path: &Path, expressions: &[Expression]) -> Result<Option<Vec<Expression>>, ValueError> {
		let mut substituted = Vec::with_capacity(expressions.len());
		for expression in expressions {
			match self.substitute(path, expression)? {
				Some(expression) => substituted.push(expression),
				None => return Ok(None),
			}
		}
		Ok(Some(substituted))
	}

	fn is_scalar_function(&mut self, name: &str) -> Result<bool, ValueError> {
		let routines = &self.context.services.routines;
		if routines.get_function(name).is_none()
			|| routines.get_procedure(name).is_some()
			|| routines.get_generator(name).is_some()
		{
			return Ok(false);
		}
		let mut tx = self.rx.reborrow();
		Ok(self.context.services.catalog.find_procedure_by_qualified_name(&mut tx, name)?.is_none())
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

fn lookup(path: &Path, name: &str) -> Option<Expression> {
	path.scopes.iter().rev().find_map(|scope| {
		scope.iter().rev().find(|(bound, _)| bound == name).map(|(_, expression)| expression.clone())
	})
}

fn pop_many(path: &mut Path, count: usize) -> Option<Vec<Expression>> {
	if path.stack.len() < count {
		return None;
	}
	Some(path.stack.split_off(path.stack.len() - count))
}

fn parameter_column(name: &str) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("")),
		name: Fragment::internal(name),
	}))
}

fn none_constant(fragment: &Fragment) -> Expression {
	Expression::Constant(ConstantExpression::None {
		fragment: fragment.clone(),
	})
}

fn constant(value: &Value, fragment: &Fragment) -> Option<Expression> {
	let text = Fragment::internal(match value {
		Value::Utf8(text) => text.clone(),
		other => other.to_string(),
	});
	let candidate = match value {
		Value::None {
			inner: ValueType::Any,
		} => return Some(none_constant(fragment)),
		Value::Bool(_) => ConstantExpression::Bool {
			fragment: text,
		},
		Value::Int8(_)
		| Value::Int16(_)
		| Value::Int32(_)
		| Value::Int64(_)
		| Value::Int128(_)
		| Value::Uint128(_)
		| Value::Decimal(_) => ConstantExpression::Number {
			fragment: text,
		},
		Value::Utf8(_) => ConstantExpression::Text {
			fragment: text,
		},
		_ => return None,
	};
	match candidate.to_value() {
		Ok(round_trip) if round_trip == *value => Some(Expression::Constant(candidate)),
		_ => None,
	}
}

fn binary(instruction: &Instruction, left: Expression, right: Expression, fragment: &Fragment) -> Option<Expression> {
	let (left, right, fragment) = (Box::new(left), Box::new(right), fragment.clone());
	Some(match instruction {
		Instruction::Add => Expression::Add(AddExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Sub => Expression::Sub(SubExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Mul => Expression::Mul(MulExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Div => Expression::Div(DivExpression {
			left,
			right,
			fragment,
		}),
		Instruction::Rem => Expression::Rem(RemExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpEq => Expression::Equal(EqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpNe => Expression::NotEqual(NotEqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpLt => Expression::LessThan(LessThanExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpLe => Expression::LessThanEqual(LessThanEqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpGt => Expression::GreaterThan(GreaterThanExpression {
			left,
			right,
			fragment,
		}),
		Instruction::CmpGe => Expression::GreaterThanEqual(GreaterThanEqExpression {
			left,
			right,
			fragment,
		}),
		Instruction::LogicAnd => Expression::And(AndExpression {
			left,
			right,
			fragment,
		}),
		Instruction::LogicOr => Expression::Or(OrExpression {
			left,
			right,
			fragment,
		}),
		Instruction::LogicXor => Expression::Xor(XorExpression {
			left,
			right,
			fragment,
		}),
		_ => return None,
	})
}

fn conditional(condition: Expression, then: Expression, otherwise: Expression, fragment: &Fragment) -> Expression {
	let otherwise = match otherwise {
		Expression::Constant(ConstantExpression::None {
			..
		}) => None,
		Expression::If(nested) => {
			let mut else_ifs = vec![ElseIfExpression {
				condition: nested.condition,
				then_expr: nested.then_expr,
				fragment: nested.fragment,
			}];
			else_ifs.extend(nested.else_ifs);
			return Expression::If(IfExpression {
				condition: Box::new(condition),
				then_expr: Box::new(then),
				else_ifs,
				else_expr: nested.else_expr,
				fragment: fragment.clone(),
			});
		}
		other => Some(Box::new(other)),
	};
	Expression::If(IfExpression {
		condition: Box::new(condition),
		then_expr: Box::new(then),
		else_ifs: Vec::new(),
		else_expr: otherwise,
		fragment: fragment.clone(),
	})
}
