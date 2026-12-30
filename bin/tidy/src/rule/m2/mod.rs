// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Attribute, Expr, Field, FieldValue, File, ImplItemFn, Item, ItemExternCrate, ItemFn, ItemImpl, ItemMod,
	ItemUse, Meta, Stmt, Token, TraitItemFn,
	punctuated::Punctuated,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line, syntax::Named};

const TEST_DYLIB: &str = "reifydb_test_dylib";

struct Finder {
	lines: Vec<Line>,
	depth: usize,
	hook: Option<usize>,
	in_trait_impl: bool,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_test_file() {
		return Vec::new();
	}
	let mut finder = Finder {
		lines: Vec::new(),
		depth: 0,
		hook: None,
		in_trait_impl: false,
	};
	finder.visit_file(file.tree);
	let misplaced = file.tree.find_misplaced();
	finder.lines.extend(misplaced);
	finder.lines
}

impl Finder {
	fn is_at_hook(&self) -> bool {
		self.hook == Some(self.depth)
	}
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
			return self.parse_args::<Meta>().as_ref().is_ok_and(Meta::is_test_condition);
		}
		path.segments.last().is_some_and(|segment| segment.ident.is_named("test"))
	}
}

trait TestCondition {
	fn is_test_condition(&self) -> bool;
}

impl TestCondition for Meta {
	fn is_test_condition(&self) -> bool {
		match self {
			Meta::Path(path) => path.is_ident("test"),
			Meta::List(list) => {
				list.path.is_ident("all")
					&& list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
						.is_ok_and(|items| items.iter().any(Meta::is_test_condition))
			}
			Meta::NameValue(_) => false,
		}
	}
}

trait TestDylibLine {
	fn is_test_dylib_line(&self) -> bool;
}

impl TestDylibLine for ItemExternCrate {
	fn is_test_dylib_line(&self) -> bool {
		let [gate] = self.attrs.as_slice() else {
			return false;
		};
		self.ident == TEST_DYLIB && self.rename.is_none() && gate.is_test_dylib_gate()
	}
}

trait TestDylibGate {
	fn is_test_dylib_gate(&self) -> bool;
}

impl TestDylibGate for Attribute {
	fn is_test_dylib_gate(&self) -> bool {
		if !self.path().is_ident("cfg") {
			return false;
		}
		let Ok(Meta::List(list)) = self.parse_args::<Meta>() else {
			return false;
		};
		let Ok(items) = list.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated) else {
			return false;
		};
		let names: Vec<&Meta> = items.iter().collect();
		let [Meta::Path(first), Meta::Path(second)] = names.as_slice() else {
			return false;
		};
		list.path.is_ident("all") && first.is_ident("test") && second.is_ident(TEST_DYLIB)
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
		let outer = self.in_trait_impl;
		self.in_trait_impl = item.trait_.is_some();
		visit::visit_item_impl(self, item);
		self.in_trait_impl = outer;
	}

	fn visit_item_use(&mut self, _: &'ast ItemUse) {}

	fn visit_item_extern_crate(&mut self, item: &'ast ItemExternCrate) {
		if item.is_test_dylib_line() {
			return;
		}
		visit::visit_item_extern_crate(self, item);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		if let Some(line) = item.attrs.find_marker_line() {
			self.lines.push(line);
			return;
		}
		visit::visit_item_fn(self, item);
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		if self.in_trait_impl {
			let outer = self.hook.replace(self.depth);
			visit::visit_impl_item_fn(self, item);
			self.hook = outer;
			return;
		}
		if let Some(line) = item.attrs.find_marker_line() {
			self.lines.push(line);
			return;
		}
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		let outer = self.hook.replace(self.depth);
		visit::visit_trait_item_fn(self, item);
		self.hook = outer;
	}

	fn visit_expr(&mut self, expr: &'ast Expr) {
		self.depth += 1;
		visit::visit_expr(self, expr);
		self.depth -= 1;
	}

	fn visit_stmt(&mut self, stmt: &'ast Stmt) {
		let outer = self.hook;
		self.hook = match stmt {
			Stmt::Item(_) => None,
			Stmt::Expr(..) => Some(self.depth + 1),
			Stmt::Local(_) | Stmt::Macro(_) => Some(self.depth),
		};
		visit::visit_stmt(self, stmt);
		self.hook = outer;
	}

	fn visit_field(&mut self, field: &'ast Field) {
		let outer = self.hook.replace(self.depth);
		visit::visit_field(self, field);
		self.hook = outer;
	}

	fn visit_field_value(&mut self, field: &'ast FieldValue) {
		let outer = self.hook.replace(self.depth);
		visit::visit_field_value(self, field);
		self.hook = outer;
	}

	fn visit_attribute(&mut self, attribute: &'ast Attribute) {
		if self.is_at_hook() {
			return;
		}
		if attribute.is_test_gate() {
			self.lines.push(Line::from(attribute.pound_token.span.start()));
		}
	}
}

#[cfg(test)]
mod tests;
