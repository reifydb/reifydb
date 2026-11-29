// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Expr, ExprIf,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line};

struct Finder {
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn find_chain_line(node: &ExprIf) -> Option<Line> {
	let (otherwise, branch) = node.else_branch.as_ref()?;
	match branch.as_ref() {
		Expr::If(_) => Some(Line::from(otherwise.span.start())),
		_ => None,
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_if(&mut self, node: &'ast ExprIf) {
		let line = find_chain_line(node);
		self.lines.extend(line);
		visit::visit_expr_if(self, node);
	}
}

#[cfg(test)]
mod tests;
