// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	ExprMethodCall,
	visit::{self, Visit},
};

use crate::rule::SourceFile;

const UNWRAP: &str = "unwrap";

struct Finder {
	lines: Vec<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if file.is_test_file() {
		return Vec::new();
	}
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_method_call(&mut self, call: &'ast ExprMethodCall) {
		visit::visit_expr_method_call(self, call);
		if call.method == UNWRAP && call.args.is_empty() {
			self.lines.push(call.method.span().start().line);
		}
	}
}

#[cfg(test)]
mod tests;
