// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::{
	expression::{
		Expression, binary::AndExpression, constant::AccessObjectExpression, reference::ColumnExpression,
	},
	interface::identifier::ColumnObject,
};
use reifydb_value::fragment::Fragment;

pub(crate) struct EquiKeyPair {
	pub left_col_name: String,
	pub right_col_name: String,
	pub left_fragment: Fragment,
	pub right_fragment: Fragment,
}

pub(crate) struct EquiJoinAnalysis {
	pub equi_keys: Vec<EquiKeyPair>,
	pub residual: Vec<Expression>,
}

pub(crate) fn extract_equi_keys(on: &[Expression]) -> EquiJoinAnalysis {
	let mut expressions = on.iter();
	if expressions.any(contains_or) {
		return keep_residual(on);
	}
	let mut leaves = Vec::new();
	for expr in on {
		flatten_and(expr, &mut leaves);
	}
	split_leaves(leaves)
}

fn keep_residual(on: &[Expression]) -> EquiJoinAnalysis {
	EquiJoinAnalysis {
		equi_keys: vec![],
		residual: on.to_vec(),
	}
}

fn split_leaves(leaves: Vec<Expression>) -> EquiJoinAnalysis {
	let mut analysis = EquiJoinAnalysis {
		equi_keys: Vec::new(),
		residual: Vec::new(),
	};
	for leaf in leaves {
		analysis.push(leaf);
	}
	analysis
}

impl EquiJoinAnalysis {
	fn push(&mut self, leaf: Expression) {
		match try_extract_equi_pair(&leaf) {
			Some(pair) => self.equi_keys.push(pair),
			None => self.residual.push(leaf),
		}
	}
}

fn contains_or(expr: &Expression) -> bool {
	match expr {
		Expression::Or(_) => true,
		Expression::And(and) => contains_or(&and.left) || contains_or(&and.right),
		_ => false,
	}
}

fn flatten_and(expr: &Expression, out: &mut Vec<Expression>) {
	match expr {
		Expression::And(and) => flatten_sides(and, out),
		other => keep_leaf(other, out),
	}
}

fn flatten_sides(and: &AndExpression, leaves: &mut Vec<Expression>) {
	flatten_and(&and.left, leaves);
	flatten_and(&and.right, leaves);
}

fn keep_leaf(leaf: &Expression, leaves: &mut Vec<Expression>) {
	leaves.push(leaf.clone());
}

fn try_extract_equi_pair(expr: &Expression) -> Option<EquiKeyPair> {
	let (column, access) = column_sides(expr)?;
	let right_fragment = access_fragment(access);
	let pair = equi_pair(column, access, right_fragment);
	Some(pair)
}

fn column_sides(expression: &Expression) -> Option<(&ColumnExpression, &AccessObjectExpression)> {
	let Expression::Equal(equal) = expression else {
		return None;
	};
	match (equal.left.as_ref(), equal.right.as_ref()) {
		(Expression::Column(column), Expression::AccessSource(access))
		| (Expression::AccessSource(access), Expression::Column(column)) => Some((column, access)),
		_ => None,
	}
}

fn equi_pair(column: &ColumnExpression, access: &AccessObjectExpression, right_fragment: Fragment) -> EquiKeyPair {
	EquiKeyPair {
		left_col_name: column.0.name.text().to_string(),
		right_col_name: access.column.name.text().to_string(),
		left_fragment: column.0.name.clone(),
		right_fragment,
	}
}

fn access_fragment(acc: &AccessObjectExpression) -> Fragment {
	let source = match &acc.column.object {
		ColumnObject::Qualified {
			name,
			..
		} => name,
		ColumnObject::Alias(alias) => alias,
	};
	Fragment::Statement {
		column: acc.column.name.column(),
		line: acc.column.name.line(),
		text: Arc::from(format!("{}.{}", source.text(), acc.column.name.text())),
	}
}
