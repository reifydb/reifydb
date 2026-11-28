// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Block, Expr, ExprForLoop, ExprIf, ExprLoop, ExprWhile, ImplItemFn, ItemFn, Stmt, TraitItemFn,
	visit::{self, Visit},
};

use crate::rule::SourceFile;

const WRAPPED_STATEMENTS_MIN: usize = 2;

struct Finder {
	lines: Vec<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines.sort_unstable();
	finder.lines
}

fn leaves(block: &Block) -> bool {
	matches!(block.stmts.last(), Some(Stmt::Expr(Expr::Return(_) | Expr::Continue(_) | Expr::Break(_), _)))
}

fn is_exempt(last: &ExprIf) -> bool {
	last.else_branch.is_some() || last.then_branch.stmts.len() < WRAPPED_STATEMENTS_MIN
}

impl Finder {
	fn check_body(&mut self, body: &Block) {
		let Some(Stmt::Expr(Expr::If(last), _)) = body.stmts.last() else {
			return;
		};
		if is_exempt(last) {
			return;
		}
		self.lines.push(last.if_token.span.start().line);
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_if(&mut self, branch: &'ast ExprIf) {
		if let Some((else_token, _)) = &branch.else_branch
			&& leaves(&branch.then_branch)
		{
			self.lines.push(else_token.span.start().line);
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
