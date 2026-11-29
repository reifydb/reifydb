// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Attribute, ItemFn,
	visit::{self, Visit},
};

use crate::rule::{
	SourceFile,
	comment::{Comment, Scan},
	position::Line,
	syntax::{DocLine, Named},
};

struct Finder<'file> {
	scan: &'file Scan,
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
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

trait TestMarker {
	fn is_test_marker(&self) -> bool;
}

impl TestMarker for Attribute {
	fn is_test_marker(&self) -> bool {
		self.path().segments.last().is_some_and(|segment| segment.ident.is_named("test"))
	}
}

trait TestFunction {
	fn is_plain_function(&self) -> bool;
}

impl TestFunction for ItemFn {
	fn is_plain_function(&self) -> bool {
		!self.attrs.iter().any(TestMarker::is_test_marker)
	}
}

impl Scan {
	fn is_above(&self, comment: &Comment, first_line: Line, fn_line: Line) -> bool {
		let Some(next_line) = comment.next_line else {
			return false;
		};
		!comment.trailing && !self.is_license(comment) && (first_line..=fn_line).contains(&next_line)
	}
}

impl<'ast> Visit<'ast> for Finder<'_> {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		visit::visit_item_fn(self, item);
		if item.is_plain_function() {
			return;
		}
		let Some(first) = item.attrs.first() else {
			return;
		};
		let first_line = Line::from(first.pound_token.span.start());
		let fn_line = Line::from(item.sig.fn_token.span.start());
		let scan = self.scan;
		let above = scan.comments.iter().filter(|comment| scan.is_above(comment, first_line, fn_line));
		self.lines.extend(above.map(|comment| comment.line));
		let doc = item.attrs.iter().find(DocLine::is_doc);
		self.lines.extend(doc.map(|attribute| Line::from(attribute.pound_token.span.start())));
	}
}

#[cfg(test)]
mod tests;
