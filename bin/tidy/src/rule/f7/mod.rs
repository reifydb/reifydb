// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	ExprLet, Ident, Item, Local, Pat, PatIdent,
	visit::{self, Visit},
};

use crate::rule::{Function, position::Line};

const LIMIT: usize = 10;

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	let Some(body) = function.body else {
		return Vec::new();
	};
	let mut locals = Locals {
		count: 0,
	};
	locals.visit_block(body);
	let is_crowded = locals.count > LIMIT;
	match is_crowded {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

struct Locals {
	count: usize,
}

impl<'ast> Visit<'ast> for Locals {
	fn visit_item(&mut self, _item: &'ast Item) {}

	fn visit_local(&mut self, node: &'ast Local) {
		self.count += node.pat.count_names();
		if let Some(init) = &node.init {
			self.visit_local_init(init);
		}
	}

	fn visit_expr_let(&mut self, node: &'ast ExprLet) {
		self.count += node.pat.count_names();
		self.visit_expr(&node.expr);
	}
}

trait NameCount {
	fn count_names(&self) -> usize;
}

impl NameCount for Pat {
	fn count_names(&self) -> usize {
		let mut names = Names {
			count: 0,
		};
		names.visit_pat(self);
		names.count
	}
}

trait LocalName {
	fn is_local_name(&self) -> bool;
}

impl LocalName for Ident {
	fn is_local_name(&self) -> bool {
		let text = self.to_string();
		text.starts_with(char::is_lowercase) || text.starts_with('_')
	}
}

struct Names {
	count: usize,
}

impl<'ast> Visit<'ast> for Names {
	fn visit_pat_ident(&mut self, node: &'ast PatIdent) {
		if node.ident.is_local_name() {
			self.count += 1;
		}
		visit::visit_pat_ident(self, node);
	}
}

#[cfg(test)]
mod tests;
