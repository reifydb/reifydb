// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::iter;

use reifydb_rql_expression::{
	AliasExpression, Expression,
	binary::{
		AddExpression, AndExpression, BetweenExpression, ContainsExpression, DivExpression, EqExpression,
		GreaterThanEqExpression, GreaterThanExpression, InExpression, LessThanEqExpression, LessThanExpression,
		MulExpression, NotEqExpression, OrExpression, RemExpression, SubExpression, XorExpression,
	},
	compound::{
		ElseIfExpression, ExtendExpression, IfExpression, ListExpression, ListItems, MapExpression,
		PrefixExpression, RecordExpression, TupleExpression,
	},
	constant::CastExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::{CallExpression, ColumnExpression, FieldAccessExpression},
};
use reifydb_value::{fragment::Fragment, value::Value};

use crate::{
	expression::compile::is_truthy,
	memory::Held,
	stack::{Callable, SymbolTable},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Need {
	NotFalse,
	NotTrue,
	True,
}

#[derive(Clone)]
pub struct Guard {
	pub column: Fragment,
	pub need: Need,
}

pub struct ExtractedUdf {
	pub callable: Callable,
	pub arg_expressions: Vec<Expression>,
	pub result_column: Fragment,
	pub name: String,
	pub fragment: Fragment,
	pub nested_steps: usize,
	pub guards: Vec<Guard>,
	_held: Held,
}

pub struct ExtractedCondition {
	pub expression: Expression,
	pub result_column: Fragment,
	pub nested_steps: usize,
	pub guards: Vec<Guard>,
}

pub enum ExtractedStep {
	Condition(ExtractedCondition),
	Call(ExtractedUdf),
}

impl Need {
	pub fn is_met(self, value: &Value) -> bool {
		match self {
			Need::NotFalse => !matches!(value, Value::Bool(false)),
			Need::NotTrue => !is_truthy(value),
			Need::True => is_truthy(value),
		}
	}
}

impl ExtractedStep {
	pub fn result_column(&self) -> &Fragment {
		match self {
			ExtractedStep::Condition(condition) => &condition.result_column,
			ExtractedStep::Call(udf) => &udf.result_column,
		}
	}

	pub fn guards(&self) -> &[Guard] {
		match self {
			ExtractedStep::Condition(condition) => &condition.guards,
			ExtractedStep::Call(udf) => &udf.guards,
		}
	}
}

struct Extractor<'s> {
	symbols: &'s SymbolTable,
	counter: &'s mut usize,
	steps: Vec<ExtractedStep>,
	guards: Vec<Guard>,
}

pub fn extract_udf_calls(
	expr: &Expression,
	symbols: &SymbolTable,
	counter: &mut usize,
) -> (Expression, Vec<ExtractedStep>) {
	let mut extractor = Extractor {
		symbols,
		counter,
		steps: Vec::new(),
		guards: Vec::new(),
	};
	let rewritten = extractor.rewrite(expr);
	(rewritten, extractor.steps)
}

impl Extractor<'_> {
	fn rewrite(&mut self, expr: &Expression) -> Expression {
		match expr {
			Expression::Call(call) => self.rewrite_call(call),

			Expression::Add(e) => Expression::Add(AddExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Sub(e) => Expression::Sub(SubExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Mul(e) => Expression::Mul(MulExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Div(e) => Expression::Div(DivExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Rem(e) => Expression::Rem(RemExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::GreaterThan(e) => Expression::GreaterThan(GreaterThanExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::GreaterThanEqual(e) => Expression::GreaterThanEqual(GreaterThanEqExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::LessThan(e) => Expression::LessThan(LessThanExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::LessThanEqual(e) => Expression::LessThanEqual(LessThanEqExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Equal(e) => Expression::Equal(EqExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::NotEqual(e) => Expression::NotEqual(NotEqExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::And(e) => {
				let (left, right) = self.rewrite_logic(&e.left, &e.right, Need::NotFalse);
				Expression::And(AndExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Or(e) => {
				let (left, right) = self.rewrite_logic(&e.left, &e.right, Need::NotTrue);
				Expression::Or(OrExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Xor(e) => Expression::Xor(XorExpression {
				left: Box::new(self.rewrite(&e.left)),
				right: Box::new(self.rewrite(&e.right)),
				fragment: e.fragment.clone(),
			}),

			Expression::Between(e) => Expression::Between(BetweenExpression {
				value: Box::new(self.rewrite(&e.value)),
				lower: Box::new(self.rewrite(&e.lower)),
				upper: Box::new(self.rewrite(&e.upper)),
				fragment: e.fragment.clone(),
			}),
			Expression::In(e) => Expression::In(InExpression {
				value: Box::new(self.rewrite(&e.value)),
				list: Box::new(self.rewrite(&e.list)),
				negated: e.negated,
				fragment: e.fragment.clone(),
			}),
			Expression::Contains(e) => Expression::Contains(ContainsExpression {
				value: Box::new(self.rewrite(&e.value)),
				list: Box::new(self.rewrite(&e.list)),
				fragment: e.fragment.clone(),
			}),
			Expression::Cast(e) => Expression::Cast(CastExpression {
				expression: Box::new(self.rewrite(&e.expression)),
				to: e.to.clone(),
				fragment: e.fragment.clone(),
			}),
			Expression::Prefix(e) => Expression::Prefix(PrefixExpression {
				operator: e.operator.clone(),
				expression: Box::new(self.rewrite(&e.expression)),
				fragment: e.fragment.clone(),
			}),
			Expression::Alias(e) => Expression::Alias(AliasExpression {
				alias: e.alias.clone(),
				expression: Box::new(self.rewrite(&e.expression)),
				fragment: e.fragment.clone(),
			}),
			Expression::If(e) => Expression::If(self.rewrite_if(e)),
			Expression::FieldAccess(e) => Expression::FieldAccess(FieldAccessExpression {
				object: Box::new(self.rewrite(&e.object)),
				field: e.field.clone(),
				fragment: e.fragment.clone(),
			}),

			Expression::Tuple(e) => Expression::Tuple(TupleExpression {
				expressions: self.rewrite_all(&e.expressions),
				fragment: e.fragment.clone(),
			}),
			Expression::List(e) => Expression::List(ListExpression {
				expressions: ListItems::Items(self.rewrite_all(e.expressions.items())),
				fragment: e.fragment.clone(),
			}),
			Expression::Map(e) => Expression::Map(MapExpression {
				expressions: self.rewrite_all(&e.expressions),
				fragment: e.fragment.clone(),
			}),
			Expression::Extend(e) => Expression::Extend(ExtendExpression {
				expressions: self.rewrite_all(&e.expressions),
				fragment: e.fragment.clone(),
			}),
			Expression::Record(e) => Expression::Record(RecordExpression {
				fields: e
					.fields
					.iter()
					.map(|(name, expression)| (name.clone(), self.rewrite(expression)))
					.collect(),
				fragment: e.fragment.clone(),
			}),

			Expression::LiftedLiteral(_) => {
				panic!("a lifted literal reached the evaluator before the copy step restored it")
			}
			Expression::Constant(_)
			| Expression::Column(_)
			| Expression::AccessSource(_)
			| Expression::Parameter(_)
			| Expression::Variable(_)
			| Expression::IsVariant(_) => expr.clone(),
		}
	}

	fn rewrite_all(&mut self, exprs: &[Expression]) -> Vec<Expression> {
		exprs.iter().map(|expr| self.rewrite(expr)).collect()
	}

	fn rewrite_call(&mut self, call: &CallExpression) -> Expression {
		let outer_steps = self.steps.len();
		let args = self.rewrite_all(&call.args);
		let name = call.func.0.text();
		if self.symbols.memory().check().is_ok()
			&& let Some(callable) = self.symbols.resolve_callable(name)
		{
			let captured = callable.captured.values().map(|shared| shared.variable().heap_size()).sum();
			let result_column = self.next_column();
			self.steps.push(ExtractedStep::Call(ExtractedUdf {
				callable,
				_held: self.symbols.memory().hold(captured),
				arg_expressions: args,
				result_column: result_column.clone(),
				name: name.to_string(),
				fragment: call.func.0.clone(),
				nested_steps: self.steps.len() - outer_steps,
				guards: self.guards.clone(),
			}));
			return column(result_column);
		}
		Expression::Call(CallExpression {
			func: call.func.clone(),
			args,
			fragment: call.fragment.clone(),
			full_fragment: call.full_fragment.clone(),
		})
	}

	fn rewrite_logic(&mut self, left: &Expression, right: &Expression, need: Need) -> (Expression, Expression) {
		let left = self.rewrite(left);
		self.rewrite_guarded(left, need, right)
	}

	fn rewrite_if(&mut self, branches: &IfExpression) -> IfExpression {
		let outer_guards = self.guards.len();
		let others = branches.else_ifs.iter().map(|else_if| (&else_if.condition, &else_if.then_expr));
		let arms: Vec<_> = iter::once((&branches.condition, &branches.then_expr)).chain(others).collect();
		let mut rewritten = Vec::with_capacity(arms.len());
		let last_call = arms
			.iter()
			.rposition(|(condition, then)| self.calls_routine(condition) || self.calls_routine(then));
		let is_called_last =
			branches.else_expr.as_deref().is_some_and(|otherwise| self.calls_routine(otherwise));
		for (index, (condition, then)) in arms.into_iter().enumerate() {
			let condition = self.rewrite(condition);
			if !is_called_last && last_call.is_none_or(|last| last <= index) {
				rewritten.push(self.rewrite_guarded(condition, Need::True, then));
				continue;
			}
			let result_column = self.add_condition(condition);
			self.guards.push(Guard {
				column: result_column.clone(),
				need: Need::True,
			});
			let then = self.rewrite(then);
			self.guards.pop();
			self.guards.push(Guard {
				column: result_column.clone(),
				need: Need::NotTrue,
			});
			rewritten.push((column(result_column), then));
		}
		let else_expr = branches.else_expr.as_deref().map(|otherwise| Box::new(self.rewrite(otherwise)));
		self.guards.truncate(outer_guards);
		let mut rewritten =
			rewritten.into_iter().map(|(condition, then)| (Box::new(condition), Box::new(then)));
		let (condition, then_expr) = rewritten.next().expect("an if has at least one condition");
		let else_ifs = rewritten
			.zip(&branches.else_ifs)
			.map(|((condition, then_expr), else_if)| ElseIfExpression {
				condition,
				then_expr,
				fragment: else_if.fragment.clone(),
			})
			.collect();
		IfExpression {
			condition,
			then_expr,
			else_ifs,
			else_expr,
			fragment: branches.fragment.clone(),
		}
	}

	fn rewrite_guarded(
		&mut self,
		condition: Expression,
		need: Need,
		guarded: &Expression,
	) -> (Expression, Expression) {
		if !self.calls_routine(guarded) {
			return (condition, self.rewrite(guarded));
		}
		let result_column = self.add_condition(condition);
		self.guards.push(Guard {
			column: result_column.clone(),
			need,
		});
		let guarded = self.rewrite(guarded);
		self.guards.pop();
		(column(result_column), guarded)
	}
	fn calls_routine(&self, expr: &Expression) -> bool {
		let mut is_found = false;
		expr.visit(|node| {
			is_found = is_found
				|| matches!(node, Expression::Call(call) if self.symbols.resolve_callable(call.func.0.text()).is_some());
		});
		is_found
	}

	fn add_condition(&mut self, expression: Expression) -> Fragment {
		let result_column = self.next_column();
		self.steps.push(ExtractedStep::Condition(ExtractedCondition {
			expression,
			result_column: result_column.clone(),
			nested_steps: self.steps.len(),
			guards: self.guards.clone(),
		}));
		result_column
	}

	fn next_column(&mut self) -> Fragment {
		let name = Fragment::internal(format!("__udf_{}", self.counter));
		*self.counter += 1;
		name
	}
}

fn column(name: Fragment) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("")),
		name,
	}))
}
