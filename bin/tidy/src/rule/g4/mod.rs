// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	PathSegment,
	ReturnType::Type,
	TypeImplTrait, TypeParamBound,
	TypeParamBound::Trait,
	TypeTraitObject,
	visit::{self, Visit},
};

use crate::rule::{Function, position::Line, syntax::Named};

const CLOSURE_TRAITS: &[&str] = &["Fn", "FnMut", "FnOnce"];

struct Finder {
	found: bool,
}

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	if function.signature_owner.is_trait() {
		return Vec::new();
	}
	let Type(_, returned) = &function.signature.output else {
		return Vec::new();
	};
	let mut finder = Finder {
		found: false,
	};
	finder.visit_type(returned);
	match finder.found {
		true => vec![function.line()],
		false => Vec::new(),
	}
}

trait ClosureBound {
	fn is_closure_bound(&self) -> bool;
}

impl ClosureBound for TypeParamBound {
	fn is_closure_bound(&self) -> bool {
		let Trait(bound) = self else {
			return false;
		};
		bound.path.segments.last().is_some_and(ClosureTrait::is_closure_trait)
	}
}

trait ClosureTrait {
	fn is_closure_trait(&self) -> bool;
}

impl ClosureTrait for PathSegment {
	fn is_closure_trait(&self) -> bool {
		CLOSURE_TRAITS.iter().any(|name| self.ident.is_named(name))
	}
}

trait ClosureObject {
	fn has_closure_bound(&self) -> bool;
}

impl ClosureObject for TypeTraitObject {
	fn has_closure_bound(&self) -> bool {
		self.bounds.iter().any(ClosureBound::is_closure_bound)
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_type_impl_trait(&mut self, _: &'ast TypeImplTrait) {
		self.found = true;
	}

	fn visit_type_trait_object(&mut self, object: &'ast TypeTraitObject) {
		if object.has_closure_bound() {
			self.found = true;
			return;
		}
		visit::visit_type_trait_object(self, object);
	}
}

#[cfg(test)]
mod tests;
