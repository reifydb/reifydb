// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::Ident;
use syn::{
	BinOp, Expr, ExprBinary, ExprClosure, ExprIf, ExprUnary, ExprWhile, File, Pat, PatGuard, Stmt, UnOp,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line};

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

trait Condition {
	fn is_named(&self) -> bool;
	fn has_let(&self) -> bool;
	fn is_question(&self) -> bool;
	fn is_plain(&self) -> bool;
	fn is_raw_answer(&self) -> bool;
}

impl Condition for Expr {
	fn is_named(&self) -> bool {
		match self {
			Expr::Let(_) => true,
			Expr::Paren(inner) => inner.expr.is_named(),
			Expr::Binary(ExprBinary {
				op: BinOp::And(_),
				left,
				right,
				..
			}) if self.has_let() => left.is_named() && right.is_named(),
			_ => self.is_question(),
		}
	}

	fn has_let(&self) -> bool {
		match self {
			Expr::Let(_) => true,
			Expr::Binary(ExprBinary {
				op: BinOp::And(_),
				left,
				right,
				..
			}) => left.has_let() || right.has_let(),
			_ => false,
		}
	}

	fn is_question(&self) -> bool {
		match self {
			Expr::Try(tried) => tried.expr.is_question(),
			Expr::Await(awaited) => awaited.base.is_question(),
			Expr::Call(call) => call.func.is_plain() && call.args.iter().all(Condition::is_plain),
			Expr::MethodCall(call) => call.receiver.is_plain() && call.args.iter().all(Condition::is_plain),
			_ => self.is_plain(),
		}
	}

	fn is_plain(&self) -> bool {
		match self {
			Expr::Path(_) | Expr::Lit(_) => true,
			Expr::Field(field) => field.base.is_plain(),
			Expr::Reference(reference) => reference.expr.is_plain(),
			Expr::Paren(inner) => inner.expr.is_plain(),
			Expr::Unary(ExprUnary {
				op: UnOp::Deref(_),
				expr,
				..
			}) => expr.is_plain(),
			Expr::Index(indexed) => indexed.expr.is_plain() && indexed.index.is_plain(),
			_ => false,
		}
	}

	fn is_raw_answer(&self) -> bool {
		match self {
			Expr::Paren(inner) => inner.expr.is_raw_answer(),
			Expr::Unary(ExprUnary {
				op: UnOp::Not(_),
				..
			}) => true,
			Expr::Binary(binary) => binary.op.is_asking(),
			_ => false,
		}
	}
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
		let Expr::MethodCall(call) = self.body.as_ref() else {
			return false;
		};
		let Expr::Path(receiver) = call.receiver.as_ref() else {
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
	let Expr::Block(body) = closure.body.as_ref() else {
		return &closure.body;
	};
	match body.block.stmts.last() {
		Some(Stmt::Expr(result, None)) => result,
		_ => &closure.body,
	}
}

trait Asking {
	fn is_asking(&self) -> bool;
}

impl Asking for BinOp {
	fn is_asking(&self) -> bool {
		matches!(
			self,
			BinOp::And(_)
				| BinOp::Or(_) | BinOp::Eq(_)
				| BinOp::Ne(_) | BinOp::Lt(_)
				| BinOp::Le(_) | BinOp::Gt(_)
				| BinOp::Ge(_)
		)
	}
}

impl Finder {
	fn check(&mut self, condition: &Expr, line: Line) {
		if condition.is_named() {
			return;
		}
		self.lines.push(line);
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_if(&mut self, node: &'ast ExprIf) {
		self.check(&node.cond, Line::from(node.if_token.span.start()));
		visit::visit_expr_if(self, node);
	}

	fn visit_expr_while(&mut self, node: &'ast ExprWhile) {
		self.check(&node.cond, Line::from(node.while_token.span.start()));
		visit::visit_expr_while(self, node);
	}

	fn visit_pat_guard(&mut self, guard: &'ast PatGuard) {
		self.check(&guard.guard, Line::from(guard.if_token.span.start()));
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
