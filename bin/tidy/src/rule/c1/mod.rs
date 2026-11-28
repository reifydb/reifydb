// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Attribute, Expr, ImplItemFn, ItemFn, ItemImpl, ItemTrait, Lit, Meta, Safety, TraitItemFn,
	token::Unsafe,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, comment::Scan};

const SAFETY_HEADING: &str = "# Safety";

struct Finder {
	lines: Vec<usize>,
	safety_lines: Vec<usize>,
	last_line: Option<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if file.is_test_file() {
		return Vec::new();
	}
	let mut finder = Finder {
		lines: Vec::new(),
		safety_lines: Vec::new(),
		last_line: None,
	};
	finder.visit_file(file.tree);
	let runs = file.scan.runs(Scan::is_source_exempt);
	finder.lines.extend(runs.iter().map(|run| run.line));
	finder.lines.sort_unstable();
	finder.lines
}

fn is_doc(attribute: &Attribute) -> bool {
	attribute.path().is_ident("doc") && matches!(attribute.meta, Meta::NameValue(_))
}

fn is_safety_heading(attribute: &Attribute) -> bool {
	let Meta::NameValue(pair) = &attribute.meta else {
		return false;
	};
	let Expr::Lit(literal) = &pair.value else {
		return false;
	};
	let Lit::Str(text) = &literal.lit else {
		return false;
	};
	text.value().trim() == SAFETY_HEADING
}

fn is_heading_missing(attributes: &[Attribute]) -> bool {
	let mut docs = attributes.iter().filter(|attribute| is_doc(attribute));
	!docs.next().is_some_and(is_safety_heading)
}

fn is_plain_attribute(attribute: &Attribute) -> bool {
	!is_doc(attribute)
}

fn is_adjacent(last_line: usize, line: usize) -> bool {
	line <= last_line + 1
}

fn find_unsafe(safety: &Safety) -> Option<&Unsafe> {
	match safety {
		Safety::Unsafe(token) => Some(token),
		_ => None,
	}
}

impl Finder {
	fn allow_safety_doc(&mut self, unsafety: Option<&Unsafe>, attributes: &[Attribute]) {
		if unsafety.is_none() {
			return;
		}
		if is_heading_missing(attributes) {
			return;
		}
		let docs = attributes.iter().filter(|attribute| is_doc(attribute));
		self.safety_lines.extend(docs.map(|attribute| attribute.pound_token.span.start().line));
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.allow_safety_doc(find_unsafe(&item.sig.safety), &item.attrs);
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		self.allow_safety_doc(find_unsafe(&item.sig.safety), &item.attrs);
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		self.allow_safety_doc(find_unsafe(&item.sig.safety), &item.attrs);
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		self.allow_safety_doc(item.unsafety.as_ref(), &item.attrs);
		visit::visit_item_impl(self, item);
	}

	fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
		self.allow_safety_doc(item.unsafety.as_ref(), &item.attrs);
		visit::visit_item_trait(self, item);
	}

	fn visit_attribute(&mut self, attribute: &'ast Attribute) {
		if is_plain_attribute(attribute) {
			return;
		}
		let line = attribute.pound_token.span.start().line;
		let continues = self.last_line.is_some_and(|last_line| is_adjacent(last_line, line));
		self.last_line = Some(attribute.bracket_token.span.close().end().line);
		let is_allowed = continues || self.safety_lines.contains(&line);
		if is_allowed {
			return;
		}
		self.lines.push(line);
	}
}

#[cfg(test)]
mod tests;
