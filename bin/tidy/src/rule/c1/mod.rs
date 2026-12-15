// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Attribute, Expr, ImplItemFn, ItemFn, ItemImpl, ItemTrait, Lit, Meta, Safety, TraitItemFn,
	token::Unsafe,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, comment::Scan, position::Line, syntax::DocLine};

const SAFETY_HEADING: &str = "# Safety";
const EXAMPLES: &str = "pkg/rust/examples/";

struct Finder {
	lines: Vec<Line>,
	safety_lines: Vec<Line>,
	last_line: Option<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_test_file() {
		return Vec::new();
	}
	if file.has_path_part(EXAMPLES) {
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

trait SafetyDoc {
	fn is_safety_heading(&self) -> bool;
}

impl SafetyDoc for Attribute {
	fn is_safety_heading(&self) -> bool {
		let Meta::NameValue(pair) = &self.meta else {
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
}

trait DocBlock {
	fn is_heading_missing(&self) -> bool;
}

impl DocBlock for [Attribute] {
	fn is_heading_missing(&self) -> bool {
		let mut docs = self.iter().filter(DocLine::is_doc);
		!docs.next().is_some_and(SafetyDoc::is_safety_heading)
	}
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
		if attributes.is_heading_missing() {
			return;
		}
		let docs = attributes.iter().filter(DocLine::is_doc);
		self.safety_lines.extend(docs.map(|attribute| Line::from(attribute.pound_token.span.start())));
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		let unsafety = find_unsafe(&item.sig.safety);
		self.allow_safety_doc(unsafety, &item.attrs);
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		let unsafety = find_unsafe(&item.sig.safety);
		self.allow_safety_doc(unsafety, &item.attrs);
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		let unsafety = find_unsafe(&item.sig.safety);
		self.allow_safety_doc(unsafety, &item.attrs);
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		let unsafety = item.unsafety.as_ref();
		self.allow_safety_doc(unsafety, &item.attrs);
		visit::visit_item_impl(self, item);
	}

	fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
		let unsafety = item.unsafety.as_ref();
		self.allow_safety_doc(unsafety, &item.attrs);
		visit::visit_item_trait(self, item);
	}

	fn visit_attribute(&mut self, attribute: &'ast Attribute) {
		if attribute.is_plain_attribute() {
			return;
		}
		let line = Line::from(attribute.pound_token.span.start());
		let continues = self.last_line.is_some_and(|last_line| last_line.is_followed_by(line));
		self.last_line = Some(Line::from(attribute.bracket_token.span.close().end()));
		let is_allowed = continues || self.safety_lines.contains(&line);
		if is_allowed {
			return;
		}
		self.lines.push(line);
	}
}

#[cfg(test)]
mod tests;
