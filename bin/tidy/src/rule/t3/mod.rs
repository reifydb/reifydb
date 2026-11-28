// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Attribute, Ident, ItemFn, Meta,
	visit::{self, Visit},
};

use crate::rule::{
	SourceFile,
	comment::{Comment, Scan},
};

struct Finder<'file> {
	scan: &'file Scan,
	lines: Vec<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if file.is_source_file() {
		return Vec::new();
	}
	let mut finder = Finder {
		scan: file.scan,
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn is_test_marker(attribute: &Attribute) -> bool {
	attribute.path().segments.last().is_some_and(|segment| is_ident(&segment.ident, "test"))
}

fn is_doc(attribute: &Attribute) -> bool {
	attribute.path().is_ident("doc") && matches!(attribute.meta, Meta::NameValue(_))
}

fn is_ident(ident: &Ident, name: &str) -> bool {
	ident == name
}

fn is_plain_function(item: &ItemFn) -> bool {
	!item.attrs.iter().any(is_test_marker)
}

fn is_above(scan: &Scan, comment: &Comment, first_line: usize, fn_line: usize) -> bool {
	let Some(next_line) = comment.next_line else {
		return false;
	};
	!comment.trailing && !scan.is_license(comment) && (first_line..=fn_line).contains(&next_line)
}

impl<'ast> Visit<'ast> for Finder<'_> {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		visit::visit_item_fn(self, item);
		if is_plain_function(item) {
			return;
		}
		let Some(first) = item.attrs.first() else {
			return;
		};
		let first_line = first.pound_token.span.start().line;
		let fn_line = item.sig.fn_token.span.start().line;
		let scan = self.scan;
		let above = scan.comments.iter().filter(|comment| is_above(scan, comment, first_line, fn_line));
		self.lines.extend(above.map(|comment| comment.line));
		let doc = item.attrs.iter().find(|attribute| is_doc(attribute));
		self.lines.extend(doc.map(|attribute| attribute.pound_token.span.start().line));
	}
}

#[cfg(test)]
mod tests;
