// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{Attribute, Expr, Lit, Meta, visit::Visit};

use crate::rule::SourceFile;

struct Finder {
	lines: Vec<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn has_reason(attribute: &Attribute) -> bool {
	let Meta::NameValue(pair) = &attribute.meta else {
		return false;
	};
	let Expr::Lit(literal) = &pair.value else {
		return false;
	};
	let Lit::Str(reason) = &literal.lit else {
		return false;
	};
	!reason.value().trim().is_empty()
}

fn is_bare_ignore(attribute: &Attribute) -> bool {
	attribute.path().is_ident("ignore") && !has_reason(attribute)
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_attribute(&mut self, attribute: &'ast Attribute) {
		if is_bare_ignore(attribute) {
			self.lines.push(attribute.pound_token.span.start().line);
		}
	}
}

#[cfg(test)]
mod tests;
