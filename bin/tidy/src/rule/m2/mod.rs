// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Attribute, File, Ident, ImplItemFn, Item, ItemFn, ItemImpl, ItemMod,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line, syntax::Named};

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
	let misplaced = file.tree.find_misplaced();
	finder.lines.extend(misplaced);
	finder.lines
}

trait Misplaced {
	fn find_misplaced(&self) -> Option<Line>;
}

impl Misplaced for File {
	fn find_misplaced(&self) -> Option<Line> {
		let position = self.items.iter().position(TestsDeclaration::is_tests_declaration)?;
		let is_last = position + 1 == self.items.len();
		if is_last {
			return None;
		}
		let Item::Mod(module) = &self.items[position] else {
			return None;
		};
		Some(Line::from(module.mod_token.span.start()))
	}
}

trait TestsDeclaration {
	fn is_tests_declaration(&self) -> bool;
}

impl TestsDeclaration for Item {
	fn is_tests_declaration(&self) -> bool {
		let Item::Mod(module) = self else {
			return false;
		};
		module.is_tests_declaration()
	}
}

impl TestsDeclaration for ItemMod {
	fn is_tests_declaration(&self) -> bool {
		self.content.is_none() && self.ident == "tests" && self.attrs.find_marker_line().is_some()
	}
}

trait Marker {
	fn find_marker_line(&self) -> Option<Line>;
}

impl Marker for [Attribute] {
	fn find_marker_line(&self) -> Option<Line> {
		let marker = self.iter().find(TestGate::is_test_gate)?;
		Some(Line::from(marker.pound_token.span.start()))
	}
}

trait TestGate {
	fn is_test_gate(&self) -> bool;
}

impl TestGate for Attribute {
	fn is_test_gate(&self) -> bool {
		let path = self.path();
		if path.is_ident("cfg") {
			return self.parse_args::<Ident>().is_ok_and(|ident| ident.is_named("test"));
		}
		path.segments.last().is_some_and(|segment| segment.ident.is_named("test"))
	}
}

impl<T> TestGate for &T
where
	T: TestGate,
{
	fn is_test_gate(&self) -> bool {
		(**self).is_test_gate()
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_mod(&mut self, item: &'ast ItemMod) {
		if item.is_tests_declaration() {
			return;
		}
		if let Some(line) = item.attrs.find_marker_line() {
			self.lines.push(line);
			return;
		}
		visit::visit_item_mod(self, item);
	}

	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		if let Some(line) = item.attrs.find_marker_line() {
			self.lines.push(line);
			return;
		}
		visit::visit_item_impl(self, item);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		if let Some(line) = item.attrs.find_marker_line() {
			self.lines.push(line);
			return;
		}
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		if let Some(line) = item.attrs.find_marker_line() {
			self.lines.push(line);
			return;
		}
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_attribute(&mut self, attribute: &'ast Attribute) {
		if attribute.is_test_gate() {
			self.lines.push(Line::from(attribute.pound_token.span.start()));
		}
	}
}

#[cfg(test)]
mod tests;
