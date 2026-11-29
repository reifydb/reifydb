// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Expr::{self, Block, If},
	ExprClosure, ExprForLoop, ExprIf, ExprLoop, ExprMatch, ExprWhile, Item,
	visit::Visit,
};

use crate::rule::{Function, position::Line};

const LIMIT: usize = 3;

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	let Some(body) = function.body else {
		return Vec::new();
	};
	let mut depth = Depth {
		current: 0,
		deepest: 0,
	};
	depth.visit_block(body);
	let is_deep = depth.deepest > LIMIT;
	match is_deep {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

trait ClosureBody {
	fn is_expression_closure(&self) -> bool;
}

impl ClosureBody for ExprClosure {
	fn is_expression_closure(&self) -> bool {
		!matches!(self.body.as_ref(), Block(_))
	}
}

struct Depth {
	current: usize,
	deepest: usize,
}

impl<'ast> Visit<'ast> for Depth {
	fn visit_item(&mut self, _item: &'ast Item) {}

	fn visit_expr_if(&mut self, node: &'ast ExprIf) {
		self.visit_expr(&node.cond);
		self.enter();
		self.visit_block(&node.then_branch);
		self.leave();
		let Some((_, otherwise)) = &node.else_branch else {
			return;
		};
		match otherwise.as_ref() {
			If(chained) => self.visit_expr_if(chained),
			other => self.visit_nested(other),
		}
	}

	fn visit_expr_match(&mut self, node: &'ast ExprMatch) {
		self.visit_expr(&node.expr);
		self.enter();
		for arm in &node.arms {
			self.visit_arm(arm);
		}
		self.leave();
	}

	fn visit_expr_for_loop(&mut self, node: &'ast ExprForLoop) {
		self.visit_expr(&node.expr);
		self.enter();
		self.visit_block(&node.body);
		self.leave();
	}

	fn visit_expr_while(&mut self, node: &'ast ExprWhile) {
		self.visit_expr(&node.cond);
		self.enter();
		self.visit_block(&node.body);
		self.leave();
	}

	fn visit_expr_loop(&mut self, node: &'ast ExprLoop) {
		self.enter();
		self.visit_block(&node.body);
		self.leave();
	}

	fn visit_expr_closure(&mut self, node: &'ast ExprClosure) {
		match node.is_expression_closure() {
			true => self.visit_expr(&node.body),
			false => self.visit_nested(&node.body),
		}
	}
}

impl Depth {
	fn visit_nested(&mut self, node: &Expr) {
		self.enter();
		self.visit_expr(node);
		self.leave();
	}

	fn enter(&mut self) {
		self.current += 1;
		self.deepest = self.deepest.max(self.current);
	}

	fn leave(&mut self) {
		self.current -= 1;
	}
}

#[cfg(test)]
mod tests;
