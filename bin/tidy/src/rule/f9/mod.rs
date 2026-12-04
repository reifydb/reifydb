// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Ident, Span};
use syn::{
	Expr,
	Expr::{Block, MethodCall, Path},
	ExprClosure, ExprIf, ExprWhile, File, Pat, PatGuard, Stmt,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line, syntax::Condition};

struct Finder {
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	judge(file.tree)
}

fn judge(tree: &File) -> Vec<Line> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(tree);
	finder.lines
}

trait Answering {
	fn is_closure_flagged(&self) -> bool;
	fn is_forwarding(&self) -> bool;
}

impl Answering for ExprClosure {
	fn is_closure_flagged(&self) -> bool {
		self.is_forwarding() || closure_result(self).is_raw_answer()
	}

	fn is_forwarding(&self) -> bool {
		let Some(argument) = closure_argument(self) else {
			return false;
		};
		let MethodCall(call) = self.body.as_ref() else {
			return false;
		};
		let Path(receiver) = call.receiver.as_ref() else {
			return false;
		};
		call.args.is_empty() && receiver.path.is_ident(argument)
	}
}

fn closure_argument(closure: &ExprClosure) -> Option<&Ident> {
	let mut inputs = closure.inputs.iter();
	let (Some(Pat::Ident(argument)), None) = (inputs.next(), inputs.next()) else {
		return None;
	};
	Some(&argument.ident)
}

fn closure_result(closure: &ExprClosure) -> &Expr {
	let Block(body) = closure.body.as_ref() else {
		return &closure.body;
	};
	match body.block.stmts.last() {
		Some(Stmt::Expr(result, None)) => result,
		_ => &closure.body,
	}
}

impl Finder {
	fn check(&mut self, condition: &Expr, span: Span) {
		if condition.is_named() {
			return;
		}
		self.lines.push(Line::from(span.start()));
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_if(&mut self, node: &'ast ExprIf) {
		self.check(&node.cond, node.if_token.span);
		visit::visit_expr_if(self, node);
	}

	fn visit_expr_while(&mut self, node: &'ast ExprWhile) {
		self.check(&node.cond, node.while_token.span);
		visit::visit_expr_while(self, node);
	}

	fn visit_pat_guard(&mut self, guard: &'ast PatGuard) {
		self.check(&guard.guard, guard.if_token.span);
		visit::visit_pat_guard(self, guard);
	}

	fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
		if closure.is_closure_flagged() {
			self.lines.push(Line::from(closure.inputs_begin.span.start()));
		}
		visit::visit_expr_closure(self, closure);
	}
}

#[cfg(test)]
mod tests;
