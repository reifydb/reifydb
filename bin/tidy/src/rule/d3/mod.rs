// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::Ident;
use syn::{
	Abi, Field, FnArg, ForeignItemFn, ImplItemFn, ItemFn, ItemForeignMod, ItemImpl, Pat, Signature, TraitItemFn,
	Type, TypePath,
	visit::{self, Visit},
};

use crate::rule::{SignatureOwner, SourceFile};

const INTEGERS: &[&str] = &["u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize"];

struct Finder {
	lines: Vec<usize>,
	signature_owner: SignatureOwner,
}

struct IntegerFinder {
	found: bool,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	let mut finder = Finder {
		lines: Vec::new(),
		signature_owner: SignatureOwner::Function,
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn is_identifier(name: &Ident) -> bool {
	name == "id" || name.to_string().ends_with("_id")
}

fn is_raw(kind: &Type) -> bool {
	let mut finder = IntegerFinder {
		found: false,
	};
	finder.visit_type(kind);
	finder.found
}

fn is_c_abi(abi: &Abi) -> bool {
	match &abi.name {
		Some(name) => name.value() == "C",
		None => true,
	}
}

fn is_c_signature(signature: &Signature) -> bool {
	signature.abi.as_ref().is_some_and(is_c_abi)
}

fn is_raw_identifier(name: &Ident, kind: &Type) -> bool {
	is_identifier(name) && is_raw(kind)
}

fn is_bare_integer(path: &TypePath) -> bool {
	path.qself.is_none() && INTEGERS.iter().any(|integer| path.path.is_ident(integer))
}

impl Finder {
	fn check_signature(&mut self, signature: &Signature) {
		if is_c_signature(signature) {
			return;
		}
		for argument in &signature.inputs {
			let FnArg::Typed(typed) = argument else {
				continue;
			};
			let Pat::Ident(pattern) = typed.pat.as_ref() else {
				continue;
			};
			self.check_name(&pattern.ident, &typed.ty);
		}
	}

	fn check_name(&mut self, name: &Ident, kind: &Type) {
		if is_raw_identifier(name, kind) {
			self.lines.push(name.span().start().line);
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
		if is_c_abi(&item.abi) {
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
		if is_bare_integer(path) {
			self.found = true;
			return;
		}
		visit::visit_type_path(self, path);
	}
}

#[cfg(test)]
mod tests;
