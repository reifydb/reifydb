// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	FnArg, GenericParam, Generics, ImplItemFn, ItemFn, ItemImpl, Signature, TraitItemFn, TypeImplTrait, TypeParam,
	visit::{self, Visit},
};

use crate::rule::{SignatureOwner, SourceFile};

struct Finder {
	lines: Vec<usize>,
	signature_owner: SignatureOwner,
}

struct ImplTraitFinder {
	line: Option<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	let mut finder = Finder {
		lines: Vec::new(),
		signature_owner: SignatureOwner::Function,
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn is_bounded(parameter: &TypeParam) -> bool {
	!parameter.bounds.is_empty()
}

impl Finder {
	fn check_arguments(&mut self, signature: &Signature) {
		for argument in &signature.inputs {
			let FnArg::Typed(typed) = argument else {
				continue;
			};
			let mut finder = ImplTraitFinder {
				line: None,
			};
			finder.visit_type(&typed.ty);
			self.lines.extend(finder.line);
		}
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_generics(&mut self, generics: &'ast Generics) {
		for parameter in &generics.params {
			let GenericParam::Type(parameter) = parameter else {
				continue;
			};
			if is_bounded(parameter) {
				self.lines.push(parameter.ident.span().start().line);
			}
		}
		visit::visit_generics(self, generics);
	}

	fn visit_item_fn(&mut self, item: &'ast ItemFn) {
		self.check_arguments(&item.sig);
		visit::visit_item_fn(self, item);
	}

	fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
		self.check_arguments(&item.sig);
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
			self.check_arguments(&item.sig);
		}
		visit::visit_impl_item_fn(self, item);
	}
}

impl<'ast> Visit<'ast> for ImplTraitFinder {
	fn visit_type_impl_trait(&mut self, node: &'ast TypeImplTrait) {
		self.line.get_or_insert(node.impl_token.span.start().line);
	}
}

#[cfg(test)]
mod tests;
