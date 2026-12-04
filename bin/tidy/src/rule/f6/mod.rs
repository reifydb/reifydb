// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Block, Expr,
	Expr::If,
	ExprForLoop, ExprIf, ExprLoop, ExprWhile, ImplItemFn, ItemFn, Stmt, TraitItemFn,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line};

const WRAPPED_STATEMENTS_MIN: usize = 2;

struct Finder {
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines.sort_unstable();
	finder.lines
}

trait Exit {
	fn leaves(&self) -> bool;
}

impl Exit for Block {
	fn leaves(&self) -> bool {
		matches!(self.stmts.last(), Some(Stmt::Expr(Expr::Return(_) | Expr::Continue(_) | Expr::Break(_), _)))
	}
}

trait Wrapper {
	fn is_exempt(&self) -> bool;
}

impl Wrapper for ExprIf {
	fn is_exempt(&self) -> bool {
		self.else_branch.is_some() || self.then_branch.stmts.len() < WRAPPED_STATEMENTS_MIN
	}
}

impl Finder {
	fn check_body(&mut self, body: &Block) {
		let Some(Stmt::Expr(If(last), _)) = body.stmts.last() else {
			return;
		};
		if last.is_exempt() {
			return;
		}
		self.lines.push(Line::from(last.if_token.span.start()));
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_if(&mut self, branch: &'ast ExprIf) {
		if let Some((else_token, _)) = &branch.else_branch
			&& branch.then_branch.leaves()
		{
			self.lines.push(Line::from(else_token.span.start()));
		}
		visit::visit_expr_if(self, branch);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.check_body(&item.block);
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		self.check_body(&item.block);
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		if let Some(body) = &item.default {
			self.check_body(body);
		}
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_expr_for_loop(&mut self, each: &'ast ExprForLoop) {
		self.check_body(&each.body);
		visit::visit_expr_for_loop(self, each);
	}

	fn visit_expr_while(&mut self, each: &'ast ExprWhile) {
		self.check_body(&each.body);
		visit::visit_expr_while(self, each);
	}

	fn visit_expr_loop(&mut self, each: &'ast ExprLoop) {
		self.check_body(&each.body);
		visit::visit_expr_loop(self, each);
	}
}

#[cfg(test)]
mod tests;
