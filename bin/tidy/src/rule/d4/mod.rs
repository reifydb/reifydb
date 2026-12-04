// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	ExprCast, ImplItemConst, ImplItemFn, ItemConst, ItemFn, TraitItemConst, TraitItemFn, Type,
	Type::Path,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line};

const INTEGER_TYPES: [&str; 12] =
	["u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize"];

struct Finder {
	lines: Vec<Line>,
	in_const: bool,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut finder = Finder {
		lines: Vec::new(),
		in_const: false,
	};
	finder.visit_file(file.tree);
	finder.lines
}

trait CastTarget {
	fn is_integer(&self) -> bool;
}

impl CastTarget for Type {
	fn is_integer(&self) -> bool {
		let Path(target) = self else {
			return false;
		};
		INTEGER_TYPES.iter().any(|name| target.path.is_ident(name))
	}
}

impl Finder {
	fn is_runtime_cast(&self, cast: &ExprCast) -> bool {
		!self.in_const && cast.ty.is_integer()
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_expr_cast(&mut self, cast: &'ast ExprCast) {
		if self.is_runtime_cast(cast) {
			self.lines.push(Line::from(cast.as_token.span.start()));
		}
		visit::visit_expr_cast(self, cast);
	}

	fn visit_item_const(&mut self, item: &'ast ItemConst) {
		let outer = self.in_const;
		self.in_const = true;
		visit::visit_item_const(self, item);
		self.in_const = outer;
	}

	fn visit_impl_item_const(&mut self, item: &'ast ImplItemConst) {
		let outer = self.in_const;
		self.in_const = true;
		visit::visit_impl_item_const(self, item);
		self.in_const = outer;
	}

	fn visit_trait_item_const(&mut self, item: &'ast TraitItemConst) {
		let outer = self.in_const;
		self.in_const = true;
		visit::visit_trait_item_const(self, item);
		self.in_const = outer;
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		let outer = self.in_const;
		self.in_const = item.sig.constness.is_some();
		visit::visit_item_fn(self, item);
		self.in_const = outer;
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		let outer = self.in_const;
		self.in_const = item.sig.constness.is_some();
		visit::visit_impl_item_fn(self, item);
		self.in_const = outer;
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		let outer = self.in_const;
		self.in_const = item.sig.constness.is_some();
		visit::visit_trait_item_fn(self, item);
		self.in_const = outer;
	}
}

#[cfg(test)]
mod tests;
