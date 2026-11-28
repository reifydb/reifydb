// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	ImplItemConst, ItemConst, ItemStatic, Lit, LitFloat, LitInt, TraitItemConst, Variant,
	visit::{self, Visit},
};

use crate::rule::SourceFile;

const BARE_MAX: u128 = 2;
const BARE_FLOATS: [f64; 3] = [0.0, 1.0, 2.0];

struct Finder {
	lines: Vec<usize>,
	named: bool,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if file.is_test_file() {
		return Vec::new();
	}
	let mut finder = Finder {
		lines: Vec::new(),
		named: false,
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn is_bare_integer(number: &LitInt) -> bool {
	number.base10_parse::<u128>().is_ok_and(is_small)
}

fn is_small(value: u128) -> bool {
	value <= BARE_MAX
}

fn is_bare_float(number: &LitFloat) -> bool {
	number.base10_parse::<f64>().is_ok_and(|value| BARE_FLOATS.contains(&value))
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_lit(&mut self, literal: &'ast Lit) {
		let bare = match literal {
			Lit::Int(number) => is_bare_integer(number),
			Lit::Float(number) => is_bare_float(number),
			_ => true,
		};
		let is_magic = !bare && !self.named;
		if is_magic {
			self.lines.push(literal.span().start().line);
		}
	}

	fn visit_item_const(&mut self, item: &'ast ItemConst) {
		let outer = self.named;
		self.named = true;
		visit::visit_item_const(self, item);
		self.named = outer;
	}

	fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
		let outer = self.named;
		self.named = true;
		visit::visit_impl_item_const(self, item);
		self.named = outer;
	}

	fn visit_trait_item_const(&mut self, item: &'ast TraitItemConst) {
		let outer = self.named;
		self.named = true;
		visit::visit_trait_item_const(self, item);
		self.named = outer;
	}

	fn visit_item_static(&mut self, item: &'ast ItemStatic) {
		let outer = self.named;
		self.named = true;
		visit::visit_item_static(self, item);
		self.named = outer;
	}

	fn visit_variant(&mut self, variant: &'ast Variant) {
		self.visit_fields(&variant.fields);
		let Some((_, value)) = &variant.discriminant else {
			return;
		};
		let outer = self.named;
		self.named = true;
		self.visit_expr(value);
		self.named = outer;
	}
}

#[cfg(test)]
mod tests;
