// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::Ident;
use syn::{
	Field, FnArg,
	FnArg::Typed,
	ForeignItemFn, ImplItemFn, ItemFn, ItemForeignMod, ItemImpl, Pat, Signature, TraitItemFn, Type, TypePath,
	visit::{self, Visit},
};

use crate::rule::{SignatureOwner, SourceFile, position::Line, syntax::Convention};

const INTEGERS: &[&str] = &["u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize"];

struct Finder {
	lines: Vec<Line>,
	signature_owner: SignatureOwner,
}

struct IntegerFinder {
	found: bool,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut finder = Finder {
		lines: Vec::new(),
		signature_owner: SignatureOwner::Function,
	};
	finder.visit_file(file.tree);
	finder.lines
}

trait Identifier {
	fn is_identifier(&self) -> bool;
	fn is_raw_identifier(&self, kind: &Type) -> bool;
}

impl Identifier for Ident {
	fn is_identifier(&self) -> bool {
		self == "id" || self.to_string().ends_with("_id")
	}

	fn is_raw_identifier(&self, kind: &Type) -> bool {
		self.is_identifier() && kind.is_raw()
	}
}

trait RawType {
	fn is_raw(&self) -> bool;
}

impl RawType for Type {
	fn is_raw(&self) -> bool {
		let mut finder = IntegerFinder {
			found: false,
		};
		finder.visit_type(self);
		finder.found
	}
}

trait ForeignSignature {
	fn is_c_signature(&self) -> bool;
}

impl ForeignSignature for Signature {
	fn is_c_signature(&self) -> bool {
		self.abi.as_ref().is_some_and(Convention::is_c)
	}
}

trait IntegerPath {
	fn is_bare_integer(&self) -> bool;
}

impl IntegerPath for TypePath {
	fn is_bare_integer(&self) -> bool {
		self.qself.is_none() && INTEGERS.iter().any(|integer| self.path.is_ident(integer))
	}
}

impl Finder {
	fn check_signature(&mut self, signature: &Signature) {
		if signature.is_c_signature() {
			return;
		}
		for argument in &signature.inputs {
			self.check_argument(argument);
		}
	}

	fn check_argument(&mut self, argument: &FnArg) {
		let Typed(typed) = argument else {
			return;
		};
		let Pat::Ident(pattern) = typed.pat.as_ref() else {
			return;
		};
		self.check_name(&pattern.ident, &typed.ty);
	}

	fn check_name(&mut self, name: &Ident, kind: &Type) {
		if name.is_raw_identifier(kind) {
			self.lines.push(Line::from(name.span().start()));
		}
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.check_signature(&item.sig);
		visit::visit_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		self.check_signature(&item.sig);
		visit::visit_trait_item_fn(self, item);
	}

	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		let outer = self.signature_owner;
		self.signature_owner = match item.trait_ {
			Some(_) => SignatureOwner::Trait,
			None => SignatureOwner::Function,
		};
		visit::visit_item_impl(self, item);
		self.signature_owner = outer;
	}

	fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
		if self.signature_owner.is_function() {
			self.check_signature(&item.sig);
		}
		visit::visit_impl_item_fn(self, item);
	}

	fn visit_item_foreign_mod(&mut self, item: &'ast ItemForeignMod) {
		if item.abi.is_c() {
			return;
		}
		visit::visit_item_foreign_mod(self, item);
	}

	fn visit_foreign_item_fn(&mut self, item: &'ast ForeignItemFn) {
		self.check_signature(&item.sig);
	}

	fn visit_field(&mut self, field: &'ast Field) {
		let Some(name) = field.ident.as_ref() else {
			return;
		};
		self.check_name(name, &field.ty);
	}
}

impl<'ast> Visit<'ast> for IntegerFinder {
	fn visit_type_path(&mut self, path: &'ast TypePath) {
		if path.is_bare_integer() {
			self.found = true;
			return;
		}
		visit::visit_type_path(self, path);
	}
}

#[cfg(test)]
mod tests;
