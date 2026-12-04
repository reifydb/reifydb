// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{Attribute, Expr::Lit, Lit::Str, Meta::NameValue, visit::Visit};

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

trait Ignore {
	fn has_reason(&self) -> bool;
	fn is_bare_ignore(&self) -> bool;
}

impl Ignore for Attribute {
	fn has_reason(&self) -> bool {
		let NameValue(pair) = &self.meta else {
			return false;
		};
		let Lit(literal) = &pair.value else {
			return false;
		};
		let Str(reason) = &literal.lit else {
			return false;
		};
		!reason.value().trim().is_empty()
	}

	fn is_bare_ignore(&self) -> bool {
		self.path().is_ident("ignore") && !self.has_reason()
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_attribute(&mut self, attribute: &'ast Attribute) {
		if attribute.is_bare_ignore() {
			self.lines.push(Line::from(attribute.pound_token.span.start()));
		}
	}
}

#[cfg(test)]
mod tests;
