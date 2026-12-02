// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use reifydb_value::fragment::Fragment;

use crate::{
	expression::{
		Expression,
		compound::PrefixOperator,
		constant::{AccessObjectExpression, ConstantExpression},
		reference::ParameterExpression,
	},
	interface::identifier::{ColumnIdentifier, ColumnObject},
};

pub fn canonical_name(expr: &Expression) -> Fragment {
	Fragment::internal(canonical_text(expr))
}

pub fn display_label(expr: &Expression) -> Fragment {
	match expr {
		Expression::Alias(alias_expr) => alias_expr.alias.0.clone(),
		Expression::Column(col_expr) => col_expr.0.name.clone(),
		Expression::AccessSource(access_expr) => access_source_name(access_expr),
		Expression::Constant(const_expr) => constant_label(const_expr),
		Expression::Variable(var) => var.fragment.clone(),
		Expression::Parameter(param) => match param {
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			} => fragment.clone(),
		},
		Expression::Type(t) => t.fragment.clone(),
		_ => canonical_name(expr),
	}
}

fn canonical_text(expr: &Expression) -> String {
	match expr {
		Expression::Alias(alias_expr) => canonical_text(&alias_expr.expression),

		Expression::Column(col_expr) => col_expr.0.name.text().to_string(),

		Expression::AccessSource(access_expr) => access_source_name(access_expr).text().to_string(),

		Expression::Constant(const_expr) => constant_canonical(const_expr),

		Expression::Variable(var) => var.fragment.text().to_string(),

		Expression::Parameter(param) => match param {
			ParameterExpression::Ordinal {
				fragment,
			}
			| ParameterExpression::Named {
				fragment,
			} => fragment.text().to_string(),
		},

		Expression::Type(t) => t.fragment.text().to_string(),

		Expression::Add(e) => binary(expr, &e.left, "+", &e.right),
		Expression::Sub(e) => binary(expr, &e.left, "-", &e.right),
		Expression::Mul(e) => binary(expr, &e.left, "*", &e.right),
		Expression::Div(e) => binary(expr, &e.left, "/", &e.right),
		Expression::Rem(e) => binary(expr, &e.left, "%", &e.right),

		Expression::GreaterThan(e) => binary(expr, &e.left, ">", &e.right),
		Expression::GreaterThanEqual(e) => binary(expr, &e.left, ">=", &e.right),
		Expression::LessThan(e) => binary(expr, &e.left, "<", &e.right),
		Expression::LessThanEqual(e) => binary(expr, &e.left, "<=", &e.right),
		Expression::Equal(e) => binary(expr, &e.left, "==", &e.right),
		Expression::NotEqual(e) => binary(expr, &e.left, "!=", &e.right),

		Expression::And(e) => binary(expr, &e.left, "and", &e.right),
		Expression::Or(e) => binary(expr, &e.left, "or", &e.right),
		Expression::Xor(e) => binary(expr, &e.left, "xor", &e.right),

		Expression::Between(e) => format!(
			"{} between {} and {}",
			child_text(expr, &e.value),
			child_text(expr, &e.lower),
			child_text(expr, &e.upper)
		),

		Expression::In(e) => {
			let kw = if e.negated {
				"not in"
			} else {
				"in"
			};
			format!("{} {} {}", child_text(expr, &e.value), kw, child_text(expr, &e.list))
		}

		Expression::Contains(e) => {
			format!("{} contains {}", child_text(expr, &e.value), child_text(expr, &e.list))
		}

		Expression::IsVariant(e) => {
			format!(
				"{} is {}::{}",
				child_text(expr, &e.expression),
				e.sumtype_name.text(),
				e.variant_name.text()
			)
		}

		Expression::Prefix(e) => {
			let op = match &e.operator {
				PrefixOperator::Minus(_) => "-",
				PrefixOperator::Plus(_) => "+",
				PrefixOperator::Not(_) => "not",
			};
			let inner = child_text(expr, &e.expression);
			match e.operator {
				PrefixOperator::Not(_) => format!("{} {}", op, inner),
				_ => format!("{}{}", op, inner),
			}
		}

		Expression::Cast(e) => {
			format!("cast({}, {})", canonical_text(&e.expression), e.to.fragment.text())
		}

		Expression::Call(call) => {
			let args = call.args.iter().map(canonical_text).collect::<Vec<_>>().join(", ");
			format!("{}({})", call.func.0.text(), args)
		}

		Expression::Tuple(t) => {
			let items = t.expressions.iter().map(canonical_text).collect::<Vec<_>>().join(", ");
			format!("({})", items)
		}

		Expression::List(l) => {
			let items = l.expressions.iter().map(canonical_text).collect::<Vec<_>>().join(", ");
			format!("[{}]", items)
		}

		Expression::Map(m) => {
			let items = m.expressions.iter().map(canonical_text).collect::<Vec<_>>().join(", ");
			format!("map({})", items)
		}

		Expression::Extend(e) => {
			let items = e.expressions.iter().map(canonical_text).collect::<Vec<_>>().join(", ");
			format!("extend({})", items)
		}

		Expression::Record(record) => {
			let fields = record
				.fields
				.iter()
				.map(|(name, value)| format!("{}: {}", name.text(), canonical_text(value)))
				.collect::<Vec<_>>()
				.join(", ");
			format!("{{{}}}", fields)
		}

		Expression::FieldAccess(fa) => {
			format!("{}.{}", canonical_text(&fa.object), fa.field.text())
		}

		Expression::If(if_expr) => {
			let mut s = format!(
				"if {} then {}",
				canonical_text(&if_expr.condition),
				canonical_text(&if_expr.then_expr)
			);
			for else_if in &if_expr.else_ifs {
				s.push_str(&format!(
					" else if {} then {}",
					canonical_text(&else_if.condition),
					canonical_text(&else_if.then_expr)
				));
			}
			if let Some(else_expr) = &if_expr.else_expr {
				s.push_str(&format!(" else {}", canonical_text(else_expr)));
			}
			s
		}
	}
}

fn binary(parent: &Expression, left: &Expression, op: &str, right: &Expression) -> String {
	format!("{} {} {}", child_text(parent, left), op, child_text(parent, right))
}

fn child_text(parent: &Expression, child: &Expression) -> String {
	let inner = canonical_text(child);
	if needs_parens(parent, child) {
		format!("({})", inner)
	} else {
		inner
	}
}

fn needs_parens(parent: &Expression, child: &Expression) -> bool {
	let p_prec = precedence(parent);
	let c_prec = precedence(child);
	c_prec < p_prec
}

fn precedence(expr: &Expression) -> u8 {
	match expr {
		Expression::Or(_) | Expression::Xor(_) => 1,
		Expression::And(_) => 2,
		Expression::Equal(_)
		| Expression::NotEqual(_)
		| Expression::GreaterThan(_)
		| Expression::GreaterThanEqual(_)
		| Expression::LessThan(_)
		| Expression::LessThanEqual(_)
		| Expression::Between(_)
		| Expression::In(_)
		| Expression::Contains(_)
		| Expression::IsVariant(_) => 3,
		Expression::Add(_) | Expression::Sub(_) => 4,
		Expression::Mul(_) | Expression::Div(_) | Expression::Rem(_) => 5,
		Expression::Prefix(_) => 6,
		Expression::Alias(a) => precedence(&a.expression),
		_ => 7,
	}
}

fn access_source_name(access_expr: &AccessObjectExpression) -> Fragment {
	let object_name = match &access_expr.column.object {
		ColumnObject::Qualified {
			name,
			..
		} => name.text(),
		ColumnObject::Alias(alias) => alias.text(),
	};
	Fragment::internal(format!("{}_{}", object_name, access_expr.column.name.text()))
}

fn constant_canonical(c: &ConstantExpression) -> String {
	match c {
		ConstantExpression::None {
			..
		} => "none".to_string(),
		ConstantExpression::Bool {
			fragment,
		}
		| ConstantExpression::Number {
			fragment,
		}
		| ConstantExpression::Temporal {
			fragment,
		}
		| ConstantExpression::Duration {
			fragment,
		} => fragment.text().to_string(),
		ConstantExpression::Text {
			fragment,
		} => format!("\"{}\"", fragment.text()),
	}
}

fn constant_label(c: &ConstantExpression) -> Fragment {
	match c {
		ConstantExpression::None {
			..
		} => Fragment::internal("none"),
		ConstantExpression::Bool {
			fragment,
		}
		| ConstantExpression::Number {
			fragment,
		}
		| ConstantExpression::Temporal {
			fragment,
		}
		| ConstantExpression::Duration {
			fragment,
		} => fragment.clone(),
		ConstantExpression::Text {
			fragment,
		} => Fragment::internal(format!("\"{}\"", fragment.text())),
	}
}

pub fn column_refs(expr: &Expression) -> Vec<&ColumnIdentifier> {
	let mut refs = Vec::new();
	expr.apply(|e| {
		match e {
			Expression::Column(col) => refs.push(&col.0),
			Expression::AccessSource(access) => refs.push(&access.column),
			_ => {}
		}
		Ok(TreeNodeRecursion::Continue)
	})
	.expect("traversal is infallible");
	refs
}

#[cfg(test)]
mod tests;
