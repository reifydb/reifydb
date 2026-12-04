// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use syn::{
	Block, Expr, ExprCall, ExprIf, ExprMethodCall, ImplItemFn, Item, ItemEnum, ItemFn, ItemStruct, Local,
	Signature, Stmt, TraitItemFn,
	spanned::Spanned,
	visit::{self, Visit},
};

use crate::rule::{
	SourceFile,
	position::Line,
	syntax::{Answer, Condition},
};

const SELF_VALUE: &str = "self";
const SELF_TYPE: &str = "Self";

struct Helpers {
	names: HashSet<String>,
	types: HashSet<String>,
}

struct Caller<'file> {
	helpers: &'file Helpers,
	found: bool,
}

struct Judge<'file> {
	helpers: &'file Helpers,
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_test_file() {
		return Vec::new();
	}
	let mut helpers = Helpers {
		names: HashSet::new(),
		types: HashSet::new(),
	};
	helpers.visit_file(file.tree);
	let mut judge = Judge {
		helpers: &helpers,
		lines: Vec::new(),
	};
	judge.visit_file(file.tree);
	judge.lines
}

impl Helpers {
	fn add(&mut self, signature: &Signature) {
		if signature.output.is_answer() {
			return;
		}
		self.names.insert(signature.ident.to_string());
	}

	fn is_owner(&self, owner: &str) -> bool {
		owner == SELF_TYPE || self.types.contains(owner)
	}
}

impl<'ast> Visit<'ast> for Helpers {
	fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
		self.types.insert(item.ident.to_string());
		visit::visit_item_struct(self, item);
	}

	fn visit_item_enum(&mut self, item: &'ast ItemEnum) {
		self.types.insert(item.ident.to_string());
		visit::visit_item_enum(self, item);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.add(&item.sig);
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		self.add(&item.sig);
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		self.add(&item.sig);
		visit::visit_trait_item_fn(self, item);
	}
}

impl<'ast> Visit<'ast> for Caller<'_> {
	fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
		let is_helper_call = call.receiver.is_self() && self.helpers.names.contains(&call.method.to_string());
		if is_helper_call {
			self.found = true;
		}
		visit::visit_expr_method_call(self, call);
	}

	fn visit_expr_call(&mut self, call: &'ast ExprCall) {
		if call.func.is_helper(self.helpers) {
			self.found = true;
		}
		visit::visit_expr_call(self, call);
	}

	fn visit_item(&mut self, _: &'ast Item) {}
}

impl Judge<'_> {
	fn judge(&mut self, signature: &Signature, body: &Block) {
		if body.is_working(self.helpers) {
			return;
		}
		for statement in body.judged(signature) {
			if statement.is_part() {
				continue;
			}
			self.lines.push(Line::from(statement.span().start()));
		}
	}
}

impl<'ast> Visit<'ast> for Judge<'_> {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.judge(&item.sig, &item.block);
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		self.judge(&item.sig, &item.block);
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		visit::visit_trait_item_fn(self, item);
		let Some(body) = &item.default else {
			return;
		};
		self.judge(&item.sig, body);
	}
}

trait Body {
	fn judged(&self, signature: &Signature) -> &[Stmt];
	fn is_working(&self, helpers: &Helpers) -> bool;
	fn is_return(&self) -> bool;
	fn is_one_step(&self) -> bool;
}

impl Body for Block {
	fn judged(&self, signature: &Signature) -> &[Stmt] {
		match self.stmts.split_last() {
			Some((Stmt::Expr(_, None), steps)) if signature.output.is_answer() => steps,
			_ => &self.stmts,
		}
	}

	fn is_working(&self, helpers: &Helpers) -> bool {
		let mut caller = Caller {
			helpers,
			found: false,
		};
		caller.visit_block(self);
		!caller.found
	}

	fn is_return(&self) -> bool {
		match self.stmts.as_slice() {
			[Stmt::Macro(_)] | [Stmt::Expr(Expr::Macro(_), _)] => true,
			[Stmt::Expr(Expr::Return(returned), _)] => {
				returned.expr.as_deref().is_none_or(Steering::is_result)
			}
			_ => false,
		}
	}

	fn is_one_step(&self) -> bool {
		match self.stmts.as_slice() {
			[Stmt::Macro(_)] => true,
			[Stmt::Expr(step, _)] => step.is_step(),
			_ => false,
		}
	}
}

trait Callee {
	fn is_self(&self) -> bool;
	fn is_helper(&self, helpers: &Helpers) -> bool;
}

impl Callee for Expr {
	fn is_self(&self) -> bool {
		let Expr::Path(value) = self else {
			return false;
		};
		value.path.is_ident(SELF_VALUE)
	}

	fn is_helper(&self, helpers: &Helpers) -> bool {
		let Expr::Path(called) = self else {
			return false;
		};
		let segments: Vec<String> =
			called.path.segments.iter().map(|segment| segment.ident.to_string()).collect();
		match segments.as_slice() {
			[name] => helpers.names.contains(name),
			[owner, name] => helpers.is_owner(owner) && helpers.names.contains(name),
			_ => false,
		}
	}
}

trait Steering {
	fn is_work(&self) -> bool;
	fn is_value(&self) -> bool;
	fn is_step(&self) -> bool;
	fn is_result(&self) -> bool;
	fn is_arm(&self) -> bool;
}

impl Steering for Expr {
	fn is_work(&self) -> bool {
		let Expr::Let(bound) = self else {
			return false;
		};
		!bound.expr.is_step()
	}

	fn is_value(&self) -> bool {
		match self {
			Expr::Tuple(tuple) => tuple.elems.iter().all(Condition::is_plain),
			_ => self.is_plain(),
		}
	}

	fn is_step(&self) -> bool {
		match self {
			Expr::Try(tried) => tried.expr.is_step(),
			Expr::Await(awaited) => awaited.base.is_step(),
			Expr::Macro(_) => true,
			Expr::Call(call) => call.func.is_plain() && call.args.iter().all(Steering::is_value),
			Expr::MethodCall(call) => call.receiver.is_plain() && call.args.iter().all(Steering::is_value),
			_ => self.is_value(),
		}
	}

	fn is_result(&self) -> bool {
		match self {
			Expr::Struct(built) => built.fields.iter().all(|field| field.expr.is_value()),
			_ => self.is_step(),
		}
	}

	fn is_arm(&self) -> bool {
		match self {
			Expr::Block(arm) => arm.block.is_one_step(),
			_ => self.is_result(),
		}
	}
}

trait Part {
	fn is_part(&self) -> bool;
}

impl Part for Stmt {
	fn is_part(&self) -> bool {
		match self {
			Stmt::Item(_) | Stmt::Macro(_) => true,
			Stmt::Local(local) => local.is_part(),
			Stmt::Expr(expression, _) => expression.is_part(),
		}
	}
}

impl Part for Local {
	fn is_part(&self) -> bool {
		let Some(init) = &self.init else {
			return true;
		};
		match &init.diverge {
			Some((_, exit)) => init.expr.is_step() && exit.is_exit(),
			None => init.expr.is_result(),
		}
	}
}

impl Part for ExprIf {
	fn is_part(&self) -> bool {
		if self.cond.is_work() {
			return false;
		}
		match &self.else_branch {
			Some((_, other)) => self.then_branch.is_one_step() && other.is_arm(),
			None => self.then_branch.is_return() || self.then_branch.is_one_step(),
		}
	}
}

impl Part for Expr {
	fn is_part(&self) -> bool {
		match self {
			Expr::If(branch) => branch.is_part(),
			Expr::Match(matched) => {
				matched.expr.is_step() && matched.arms.iter().all(|arm| arm.body.is_arm())
			}
			Expr::ForLoop(looped) => looped.expr.is_step() && looped.body.is_one_step(),
			Expr::While(looped) => looped.body.is_one_step(),
			Expr::Loop(looped) => looped.body.is_one_step(),
			Expr::Assign(assigned) => assigned.left.is_plain() && assigned.right.is_value(),
			Expr::Return(returned) => returned.expr.as_deref().is_none_or(Steering::is_result),
			_ => self.is_result(),
		}
	}
}

trait Exit {
	fn is_exit(&self) -> bool;
}

impl Exit for Expr {
	fn is_exit(&self) -> bool {
		let Expr::Block(exit) = self else {
			return false;
		};
		exit.block.is_return()
	}
}

#[cfg(test)]
mod tests;
