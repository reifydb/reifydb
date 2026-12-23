// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::{
	Expression,
	compound::{ListItems, PrefixOperator},
	constant::ConstantExpression,
	identifier::{ColumnIdentifier, ColumnObject},
	reference::ParameterExpression,
};

impl Expression {
	pub fn visit<'a, F>(&'a self, mut visitor: F)
	where
		F: FnMut(&'a Expression),
	{
		visit_node(self, &mut visitor);
	}

	pub fn visit_mut(&mut self, visitor: &mut dyn FnMut(&mut Expression)) {
		visitor(self);
		children_mut(self, &mut |child| child.visit_mut(visitor));
	}

	pub fn visit_fragments_mut(&mut self, visitor: &mut dyn FnMut(&mut Fragment)) {
		self.visit_mut(&mut |expression| node_fragments_mut(expression, visitor));
	}

	pub fn has_lifted(&self) -> bool {
		self.exists(|expression| {
			matches!(expression, Expression::LiftedLiteral(_))
				|| matches!(expression, Expression::List(list) if matches!(list.expressions, ListItems::Run { .. }))
		})
	}

	pub fn exists<F>(&self, mut predicate: F) -> bool
	where
		F: FnMut(&Expression) -> bool,
	{
		exists_node(self, &mut predicate)
	}
}

fn visit_node<'a, F>(expr: &'a Expression, visitor: &mut F)
where
	F: FnMut(&'a Expression),
{
	visitor(expr);
	for child in children(expr) {
		visit_node(child, visitor);
	}
}

fn exists_node<F>(expr: &Expression, predicate: &mut F) -> bool
where
	F: FnMut(&Expression) -> bool,
{
	if predicate(expr) {
		return true;
	}
	for child in children(expr) {
		if exists_node(child, predicate) {
			return true;
		}
	}
	false
}

fn children(expr: &Expression) -> Vec<&Expression> {
	match expr {
		Expression::AccessSource(_)
		| Expression::Constant(_)
		| Expression::LiftedLiteral(_)
		| Expression::Column(_)
		| Expression::Parameter(_)
		| Expression::Variable(_) => vec![],
		Expression::Alias(e) => vec![&e.expression],
		Expression::Cast(e) => vec![&e.expression],
		Expression::Prefix(e) => vec![&e.expression],
		Expression::IsVariant(e) => vec![&e.expression],
		Expression::FieldAccess(e) => vec![&e.object],
		Expression::Add(e) => vec![&e.left, &e.right],
		Expression::Div(e) => vec![&e.left, &e.right],
		Expression::Rem(e) => vec![&e.left, &e.right],
		Expression::Mul(e) => vec![&e.left, &e.right],
		Expression::Sub(e) => vec![&e.left, &e.right],
		Expression::GreaterThan(e) => vec![&e.left, &e.right],
		Expression::GreaterThanEqual(e) => vec![&e.left, &e.right],
		Expression::LessThan(e) => vec![&e.left, &e.right],
		Expression::LessThanEqual(e) => vec![&e.left, &e.right],
		Expression::Equal(e) => vec![&e.left, &e.right],
		Expression::NotEqual(e) => vec![&e.left, &e.right],
		Expression::And(e) => vec![&e.left, &e.right],
		Expression::Or(e) => vec![&e.left, &e.right],
		Expression::Xor(e) => vec![&e.left, &e.right],
		Expression::Between(e) => vec![&e.value, &e.lower, &e.upper],
		Expression::In(e) => vec![&e.value, &e.list],
		Expression::Contains(e) => vec![&e.value, &e.list],
		Expression::Call(e) => e.args.iter().collect(),
		Expression::Tuple(e) => e.expressions.iter().collect(),
		Expression::List(e) => match &e.expressions {
			ListItems::Items(items) => items.iter().collect(),
			ListItems::Run {
				..
			} => vec![],
		},
		Expression::Map(e) => e.expressions.iter().collect(),
		Expression::Extend(e) => e.expressions.iter().collect(),
		Expression::Record(e) => e.fields.iter().map(|(_, expr)| expr).collect(),
		Expression::If(e) => {
			let mut out: Vec<&Expression> = vec![&e.condition, &e.then_expr];
			for else_if in &e.else_ifs {
				out.push(&else_if.condition);
				out.push(&else_if.then_expr);
			}
			if let Some(else_expr) = &e.else_expr {
				out.push(else_expr);
			}
			out
		}
	}
}

fn children_mut(expr: &mut Expression, visitor: &mut dyn FnMut(&mut Expression)) {
	match expr {
		Expression::AccessSource(_)
		| Expression::Constant(_)
		| Expression::LiftedLiteral(_)
		| Expression::Column(_)
		| Expression::Parameter(_)
		| Expression::Variable(_) => {}
		Expression::Alias(e) => visitor(&mut e.expression),
		Expression::Cast(e) => visitor(&mut e.expression),
		Expression::Prefix(e) => visitor(&mut e.expression),
		Expression::IsVariant(e) => visitor(&mut e.expression),
		Expression::FieldAccess(e) => visitor(&mut e.object),
		Expression::Add(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Div(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Rem(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Mul(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Sub(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::GreaterThan(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::GreaterThanEqual(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::LessThan(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::LessThanEqual(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Equal(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::NotEqual(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::And(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Or(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Xor(e) => {
			visitor(&mut e.left);
			visitor(&mut e.right);
		}
		Expression::Between(e) => {
			visitor(&mut e.value);
			visitor(&mut e.lower);
			visitor(&mut e.upper);
		}
		Expression::In(e) => {
			visitor(&mut e.value);
			visitor(&mut e.list);
		}
		Expression::Contains(e) => {
			visitor(&mut e.value);
			visitor(&mut e.list);
		}
		Expression::Call(e) => e.args.iter_mut().for_each(visitor),
		Expression::Tuple(e) => e.expressions.iter_mut().for_each(visitor),
		Expression::List(e) => {
			if let ListItems::Items(items) = &mut e.expressions {
				items.iter_mut().for_each(visitor);
			}
		}
		Expression::Map(e) => e.expressions.iter_mut().for_each(visitor),
		Expression::Extend(e) => e.expressions.iter_mut().for_each(visitor),
		Expression::Record(e) => e.fields.iter_mut().for_each(|(_, value)| visitor(value)),
		Expression::If(e) => {
			visitor(&mut e.condition);
			visitor(&mut e.then_expr);
			for else_if in &mut e.else_ifs {
				visitor(&mut else_if.condition);
				visitor(&mut else_if.then_expr);
			}
			if let Some(else_expr) = &mut e.else_expr {
				visitor(else_expr);
			}
		}
	}
}

fn node_fragments_mut(expr: &mut Expression, visitor: &mut dyn FnMut(&mut Fragment)) {
	match expr {
		Expression::AccessSource(e) => column_fragments_mut(&mut e.column, visitor),
		Expression::Column(e) => column_fragments_mut(&mut e.0, visitor),
		Expression::Constant(e) => visitor(e.fragment_mut()),
		Expression::LiftedLiteral(e) => visitor(e.constant.fragment_mut()),
		Expression::Parameter(
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			},
		) => visitor(fragment),
		Expression::Variable(e) => visitor(&mut e.fragment),
		Expression::Alias(e) => {
			visitor(&mut e.alias.0);
			visitor(&mut e.fragment);
		}
		Expression::Cast(e) => {
			visitor(&mut e.fragment);
			visitor(&mut e.to.fragment);
		}
		Expression::Prefix(e) => {
			let (PrefixOperator::Minus(operator)
			| PrefixOperator::Plus(operator)
			| PrefixOperator::Not(operator)) = &mut e.operator;
			visitor(operator);
			visitor(&mut e.fragment);
		}
		Expression::IsVariant(e) => {
			visitor(&mut e.sumtype_name);
			visitor(&mut e.variant_name);
			visitor(&mut e.fragment);
		}
		Expression::FieldAccess(e) => {
			visitor(&mut e.field);
			visitor(&mut e.fragment);
		}
		Expression::Add(e) => visitor(&mut e.fragment),
		Expression::Div(e) => visitor(&mut e.fragment),
		Expression::Rem(e) => visitor(&mut e.fragment),
		Expression::Mul(e) => visitor(&mut e.fragment),
		Expression::Sub(e) => visitor(&mut e.fragment),
		Expression::GreaterThan(e) => visitor(&mut e.fragment),
		Expression::GreaterThanEqual(e) => visitor(&mut e.fragment),
		Expression::LessThan(e) => visitor(&mut e.fragment),
		Expression::LessThanEqual(e) => visitor(&mut e.fragment),
		Expression::Equal(e) => visitor(&mut e.fragment),
		Expression::NotEqual(e) => visitor(&mut e.fragment),
		Expression::And(e) => visitor(&mut e.fragment),
		Expression::Or(e) => visitor(&mut e.fragment),
		Expression::Xor(e) => visitor(&mut e.fragment),
		Expression::Between(e) => visitor(&mut e.fragment),
		Expression::In(e) => visitor(&mut e.fragment),
		Expression::Contains(e) => visitor(&mut e.fragment),
		Expression::Call(e) => {
			visitor(&mut e.func.0);
			visitor(&mut e.fragment);
			visitor(&mut e.full_fragment);
		}
		Expression::Tuple(e) => visitor(&mut e.fragment),
		Expression::List(e) => visitor(&mut e.fragment),
		Expression::Map(e) => visitor(&mut e.fragment),
		Expression::Extend(e) => visitor(&mut e.fragment),
		Expression::Record(e) => {
			for (name, _) in &mut e.fields {
				visitor(name);
			}
			visitor(&mut e.fragment);
		}
		Expression::If(e) => {
			for else_if in &mut e.else_ifs {
				visitor(&mut else_if.fragment);
			}
			visitor(&mut e.fragment);
		}
	}
}

fn column_fragments_mut(column: &mut ColumnIdentifier, visitor: &mut dyn FnMut(&mut Fragment)) {
	match &mut column.object {
		ColumnObject::Qualified {
			namespace,
			name,
		} => {
			visitor(namespace);
			visitor(name);
		}
		ColumnObject::Alias(alias) => visitor(alias),
	}
	visitor(&mut column.name);
}

impl ConstantExpression {
	pub fn fragment(&self) -> &Fragment {
		match self {
			ConstantExpression::None {
				fragment,
			}
			| ConstantExpression::Bool {
				fragment,
			}
			| ConstantExpression::Number {
				fragment,
			}
			| ConstantExpression::Text {
				fragment,
			}
			| ConstantExpression::Temporal {
				fragment,
			}
			| ConstantExpression::Duration {
				fragment,
			} => fragment,
		}
	}

	fn fragment_mut(&mut self) -> &mut Fragment {
		match self {
			ConstantExpression::None {
				fragment,
			}
			| ConstantExpression::Bool {
				fragment,
			}
			| ConstantExpression::Number {
				fragment,
			}
			| ConstantExpression::Text {
				fragment,
			}
			| ConstantExpression::Temporal {
				fragment,
			}
			| ConstantExpression::Duration {
				fragment,
			} => fragment,
		}
	}
}
