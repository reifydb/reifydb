// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	ReturnType, TypeImplTrait, TypeParamBound, TypeTraitObject,
	visit::{self, Visit},
};

use crate::rule::{Function, SignatureOwner};

const CLOSURE_TRAITS: &[&str] = &["Fn", "FnMut", "FnOnce"];

struct Finder {
	found: bool,
}

pub(crate) fn breaks(function: &Function) -> bool {
	if function.signature_owner == SignatureOwner::Trait {
		return false;
	}
	let ReturnType::Type(_, returned) = &function.signature.output else {
		return false;
	};
	let mut finder = Finder {
		found: false,
	};
	finder.visit_type(returned);
	finder.found
}

fn is_closure_bound(bound: &TypeParamBound) -> bool {
	let TypeParamBound::Trait(bound) = bound else {
		return false;
	};
	bound.path.segments.last().is_some_and(|segment| CLOSURE_TRAITS.iter().any(|name| segment.ident == name))
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_type_impl_trait(&mut self, _: &'ast TypeImplTrait) {
		self.found = true;
	}

	fn visit_type_trait_object(&mut self, object: &'ast TypeTraitObject) {
		if object.bounds.iter().any(is_closure_bound) {
			self.found = true;
			return;
		}
		visit::visit_type_trait_object(self, object);
	}
}

#[cfg(test)]
mod tests;
