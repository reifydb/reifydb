// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	slice,
};

use reifydb_rql_evaluate::tree::Layout;
use reifydb_rql_expression::{
	AliasExpression, Expression,
	binary::{AndExpression, EqExpression, InExpression, NotEqExpression, OrExpression, XorExpression},
	compound::{ListExpression, ListItems, PrefixExpression, PrefixOperator, TupleExpression},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ColumnExpression,
};
use reifydb_value::{
	fragment::Fragment,
	value::{Value, dictionary::DictionaryId},
};

pub(crate) struct Binder<'a> {
	pub(crate) columns: &'a Layout<'a>,
	pub(crate) dictionary_columns: &'a HashMap<usize, DictionaryId>,
	pub(crate) ids: Vec<usize>,
	pub(crate) literals: Vec<(usize, Value)>,
	pub(crate) absent: &'a [bool],
}

impl Binder<'_> {
	pub(crate) fn top(&mut self, expression: &Expression, passing: bool) -> Expression {
		if passing {
			if let Some((index, _)) = self.dictionary_column(expression) {
				return self.id(index);
			}
			if let Expression::Alias(alias) = expression
				&& let Some((index, _)) = self.dictionary_column(&alias.expression)
			{
				return Expression::Alias(AliasExpression {
					alias: alias.alias.clone(),
					expression: Box::new(self.id(index)),
					fragment: alias.fragment.clone(),
				});
			}
		}
		self.bind(expression)
	}

	fn bind(&mut self, expression: &Expression) -> Expression {
		match expression {
			Expression::And(e) => Expression::And(AndExpression {
				left: Box::new(self.bind(&e.left)),
				right: Box::new(self.bind(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Or(e) => Expression::Or(OrExpression {
				left: Box::new(self.bind(&e.left)),
				right: Box::new(self.bind(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Xor(e) => Expression::Xor(XorExpression {
				left: Box::new(self.bind(&e.left)),
				right: Box::new(self.bind(&e.right)),
				fragment: e.fragment.clone(),
			}),
			Expression::Tuple(e) if e.expressions.len() == 1 => Expression::Tuple(TupleExpression {
				expressions: vec![self.bind(&e.expressions[0])],
				fragment: e.fragment.clone(),
			}),
			Expression::Prefix(e) if matches!(e.operator, PrefixOperator::Not(_)) => {
				Expression::Prefix(PrefixExpression {
					operator: e.operator.clone(),
					expression: Box::new(self.bind(&e.expression)),
					fragment: e.fragment.clone(),
				})
			}
			Expression::Equal(e) => match self.pair(&e.left, &e.right) {
				Some((left, right)) => Expression::Equal(EqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: e.fragment.clone(),
				}),
				None => expression.clone(),
			},
			Expression::NotEqual(e) => match self.pair(&e.left, &e.right) {
				Some((left, right)) => Expression::NotEqual(NotEqExpression {
					left: Box::new(left),
					right: Box::new(right),
					fragment: e.fragment.clone(),
				}),
				None => expression.clone(),
			},
			Expression::In(e) => match self.list(&e.value, &e.list) {
				Some((value, list)) => Expression::In(InExpression {
					value: Box::new(value),
					list: Box::new(list),
					negated: e.negated,
					fragment: e.fragment.clone(),
				}),
				None => expression.clone(),
			},
			_ => expression.clone(),
		}
	}

	fn pair(&mut self, left: &Expression, right: &Expression) -> Option<(Expression, Expression)> {
		match (self.dictionary_column(left), self.dictionary_column(right)) {
			(Some((l, ld)), Some((r, rd))) if ld == rd => Some((self.id(l), self.id(r))),
			(Some((index, _)), None) => {
				let text = text_constant(right)?;
				if self.absent(index, &text) {
					return None;
				}
				Some((self.id(index), self.literal(index, text)))
			}
			(None, Some((index, _))) => {
				let text = text_constant(left)?;
				if self.absent(index, &text) {
					return None;
				}
				Some((self.literal(index, text), self.id(index)))
			}
			_ => None,
		}
	}

	fn list(&mut self, value: &Expression, list: &Expression) -> Option<(Expression, Expression)> {
		let (index, _) = self.dictionary_column(value)?;
		let items = match list {
			Expression::Tuple(tuple) => tuple.expressions.as_slice(),
			Expression::List(list) => list.expressions.items(),
			single => slice::from_ref(single),
		};
		let texts: Vec<Value> = items.iter().map(text_constant).collect::<Option<_>>()?;
		if texts.iter().any(|text| self.absent(index, text)) {
			return None;
		}
		let bound: Vec<Expression> = texts.into_iter().map(|text| self.literal(index, text)).collect();
		let list = match list {
			Expression::Tuple(tuple) => Expression::Tuple(TupleExpression {
				expressions: bound,
				fragment: tuple.fragment.clone(),
			}),
			Expression::List(list) => Expression::List(ListExpression {
				expressions: ListItems::Items(bound),
				fragment: list.fragment.clone(),
			}),
			_ => bound.into_iter().next().expect("a single list item binds to one literal"),
		};
		Some((self.id(index), list))
	}

	fn dictionary_column(&self, expression: &Expression) -> Option<(usize, DictionaryId)> {
		let Expression::Column(column) = expression else {
			return None;
		};
		let index = self.columns.resolve(column.0.name.text())?;
		self.dictionary_columns.get(&index).map(|dictionary| (index, *dictionary))
	}

	fn id(&mut self, index: usize) -> Expression {
		let slot = match self.ids.iter().position(|p| *p == index) {
			Some(slot) => slot,
			None => {
				self.ids.push(index);
				self.ids.len() - 1
			}
		};
		synthetic(id_name(slot))
	}

	fn absent(&self, index: usize, text: &Value) -> bool {
		self.literals
			.iter()
			.position(|(p, v)| *p == index && v == text)
			.is_some_and(|slot| self.absent.get(slot) == Some(&true))
	}

	fn literal(&mut self, index: usize, text: Value) -> Expression {
		let slot = match self.literals.iter().position(|(p, v)| *p == index && *v == text) {
			Some(slot) => slot,
			None => {
				self.literals.push((index, text));
				self.literals.len() - 1
			}
		};
		synthetic(literal_name(slot))
	}
}

fn text_constant(expression: &Expression) -> Option<Value> {
	match expression {
		Expression::Constant(ConstantExpression::Text {
			fragment,
		}) => Some(Value::Utf8(fragment.text().to_string())),
		_ => None,
	}
}

fn synthetic(name: String) -> Expression {
	Expression::Column(ColumnExpression(ColumnIdentifier {
		object: ColumnObject::Alias(Fragment::internal("")),
		name: Fragment::internal(name),
	}))
}

pub(crate) fn id_name(slot: usize) -> String {
	format!("__dictionary_id_{slot}")
}

pub(crate) fn literal_name(slot: usize) -> String {
	format!("__dictionary_literal_{slot}")
}

pub(crate) fn collect_mentions<'e>(expression: &'e Expression, names: &mut HashSet<&'e str>) {
	match expression {
		Expression::Column(column) => {
			names.insert(column.0.name.text());
		}
		Expression::AccessSource(access) => {
			names.insert(access.column.name.text());
		}
		Expression::LiftedLiteral(_) => {
			panic!("a lifted literal reached a flow before the copy step restored it")
		}
		Expression::Constant(_)
		| Expression::Parameter(_)
		| Expression::Variable(_)
		| Expression::IsVariant(_) => {}
		Expression::Call(e) => collect_all(&e.args, names),
		Expression::Add(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Sub(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Mul(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Div(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Rem(e) => collect_all([&*e.left, &*e.right], names),
		Expression::GreaterThan(e) => collect_all([&*e.left, &*e.right], names),
		Expression::GreaterThanEqual(e) => collect_all([&*e.left, &*e.right], names),
		Expression::LessThan(e) => collect_all([&*e.left, &*e.right], names),
		Expression::LessThanEqual(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Equal(e) => collect_all([&*e.left, &*e.right], names),
		Expression::NotEqual(e) => collect_all([&*e.left, &*e.right], names),
		Expression::And(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Or(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Xor(e) => collect_all([&*e.left, &*e.right], names),
		Expression::Between(e) => collect_all([&*e.value, &*e.lower, &*e.upper], names),
		Expression::In(e) => collect_all([&*e.value, &*e.list], names),
		Expression::Contains(e) => collect_all([&*e.value, &*e.list], names),
		Expression::Cast(e) => collect_mentions(&e.expression, names),
		Expression::Prefix(e) => collect_mentions(&e.expression, names),
		Expression::Alias(e) => collect_mentions(&e.expression, names),
		Expression::FieldAccess(e) => collect_mentions(&e.object, names),
		Expression::If(e) => {
			collect_all([&*e.condition, &*e.then_expr], names);
			for branch in &e.else_ifs {
				collect_all([&*branch.condition, &*branch.then_expr], names);
			}
			collect_all(e.else_expr.as_deref(), names);
		}
		Expression::Tuple(e) => collect_all(&e.expressions, names),
		Expression::List(e) => collect_all(e.expressions.items(), names),
		Expression::Map(e) => collect_all(&e.expressions, names),
		Expression::Extend(e) => collect_all(&e.expressions, names),
		Expression::Record(e) => collect_all(e.fields.iter().map(|(_, item)| item), names),
	}
}

fn collect_all<'e>(expressions: impl IntoIterator<Item = &'e Expression>, names: &mut HashSet<&'e str>) {
	for expression in expressions {
		collect_mentions(expression, names);
	}
}
