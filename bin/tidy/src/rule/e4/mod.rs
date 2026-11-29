// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	ExprMethodCall,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line};

const UNWRAP: &str = "unwrap";

struct Finder {
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_test_file() {
		return Vec::new();
	}
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

trait Unwrap {
	fn is_bare_unwrap(&self) -> bool;
}

impl Unwrap for ExprMethodCall {
	fn is_bare_unwrap(&self) -> bool {
		self.method == UNWRAP && self.args.is_empty()
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
		visit::visit_expr_method_call(self, call);
		if call.is_bare_unwrap() {
			self.lines.push(Line::from(call.method.span().start()));
		}
	}
}

#[cfg(test)]
mod tests;
