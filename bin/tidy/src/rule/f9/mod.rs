// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::Ident;
use syn::{
	BinOp, Expr, ExprBinary, ExprClosure, ExprIf, ExprUnary, ExprWhile, File, Pat, PatGuard, Stmt, UnOp,
	visit::{self, Visit},
};

use crate::rule::SourceFile;

struct Finder {
	lines: Vec<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	judge(file.tree)
}

fn judge(tree: &File) -> Vec<usize> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(tree);
	finder.lines
}

fn is_named(condition: &Expr) -> bool {
	match condition {
		Expr::Let(_) => true,
		Expr::Paren(inner) => is_named(&inner.expr),
		Expr::Binary(ExprBinary {
			op: BinOp::And(_),
			left,
			right,
			..
		}) if has_let(condition) => is_named(left) && is_named(right),
		_ => is_question(condition),
	}
}

fn has_let(chain: &Expr) -> bool {
	match chain {
		Expr::Let(_) => true,
		Expr::Binary(ExprBinary {
			op: BinOp::And(_),
			left,
			right,
			..
		}) => has_let(left) || has_let(right),
		_ => false,
	}
}

fn is_question(asked: &Expr) -> bool {
	match asked {
		Expr::Try(tried) => is_question(&tried.expr),
		Expr::Await(awaited) => is_question(&awaited.base),
		Expr::Call(call) => is_plain(&call.func) && call.args.iter().all(is_plain),
		Expr::MethodCall(call) => is_plain(&call.receiver) && call.args.iter().all(is_plain),
		_ => is_plain(asked),
	}
}

fn is_plain(value: &Expr) -> bool {
	match value {
		Expr::Path(_) | Expr::Lit(_) => true,
		Expr::Field(field) => is_plain(&field.base),
		Expr::Reference(reference) => is_plain(&reference.expr),
		Expr::Paren(inner) => is_plain(&inner.expr),
		Expr::Unary(ExprUnary {
			op: UnOp::Deref(_),
			expr,
			..
		}) => is_plain(expr),
		Expr::Index(indexed) => is_plain(&indexed.expr) && is_plain(&indexed.index),
		_ => false,
	}
}

fn is_closure_flagged(closure: &ExprClosure) -> bool {
	is_forwarding(closure) || is_raw_answer(closure_result(closure))
}

fn is_forwarding(closure: &ExprClosure) -> bool {
	let Some(argument) = closure_argument(closure) else {
		return false;
	};
	let Expr::MethodCall(call) = closure.body.as_ref() else {
		return false;
	};
	let Expr::Path(receiver) = call.receiver.as_ref() else {
		return false;
	};
	call.args.is_empty() && receiver.path.is_ident(argument)
}

fn closure_argument(closure: &ExprClosure) -> Option<&Ident> {
	let mut inputs = closure.inputs.iter();
	let (Some(Pat::Ident(argument)), None) = (inputs.next(), inputs.next()) else {
		return None;
	};
	Some(&argument.ident)
}

fn closure_result(closure: &ExprClosure) -> &Expr {
	let Expr::Block(body) = closure.body.as_ref() else {
		return &closure.body;
	};
	match body.block.stmts.last() {
		Some(Stmt::Expr(result, None)) => result,
		_ => &closure.body,
	}
}

fn is_raw_answer(result: &Expr) -> bool {
	match result {
		Expr::Paren(inner) => is_raw_answer(&inner.expr),
		Expr::Unary(ExprUnary {
			op: UnOp::Not(_),
			..
		}) => true,
		Expr::Binary(binary) => is_asking(&binary.op),
		_ => false,
	}
}

fn is_asking(operator: &BinOp) -> bool {
	matches!(
		operator,
		BinOp::And(_)
			| BinOp::Or(_) | BinOp::Eq(_)
			| BinOp::Ne(_) | BinOp::Lt(_)
			| BinOp::Le(_) | BinOp::Gt(_)
			| BinOp::Ge(_)
	)
}

impl Finder {
	fn check(&mut self, condition: &Expr, line: usize) {
		if is_named(condition) {
			return;
		}
		self.lines.push(line);
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_if(&mut self, node: &'ast ExprIf) {
		self.check(&node.cond, node.if_token.span.start().line);
		visit::visit_expr_if(self, node);
	}

	fn visit_expr_while(&mut self, node: &'ast ExprWhile) {
		self.check(&node.cond, node.while_token.span.start().line);
		visit::visit_expr_while(self, node);
	}

	fn visit_pat_guard(&mut self, guard: &'ast PatGuard) {
		self.check(&guard.guard, guard.if_token.span.start().line);
		visit::visit_pat_guard(self, guard);
	}

	fn visit_expr_closure(&mut self, closure: &'ast ExprClosure) {
		if is_closure_flagged(closure) {
			self.lines.push(closure.inputs_begin.span.start().line);
		}
		visit::visit_expr_closure(self, closure);
	}
}

#[cfg(test)]
mod tests;
