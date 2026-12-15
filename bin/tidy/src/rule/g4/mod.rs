// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use proc_macro2::Ident;
use syn::{
	ImplItemType, ItemType, Path, PathSegment, ReturnType, Type, TypeImplTrait, TypeParamBound, TypeTraitObject,
	UseName, UsePath, UseRename,
	visit::{self, Visit},
};

use crate::rule::{Function, SourceFile, position::Line, syntax::Named};

const CLOSURE_TRAITS: &[&str] = &["Fn", "FnMut", "FnOnce"];

const ADAPTORS: &[&str] = &[
	"Chain",
	"Cloned",
	"Copied",
	"Cycle",
	"Enumerate",
	"Filter",
	"FilterMap",
	"FlatMap",
	"Flatten",
	"Fuse",
	"Inspect",
	"Map",
	"MapWhile",
	"Peekable",
	"Rev",
	"Scan",
	"Skip",
	"SkipWhile",
	"StepBy",
	"Take",
	"TakeWhile",
	"Zip",
];

const STANDARD_ROOTS: &[&str] = &["std", "core"];

const ITERATOR_MODULE: &str = "iter";

struct Finder {
	found: bool,
}

struct Imports {
	parents: Vec<String>,
	adaptors: HashSet<String>,
}

struct AliasFinder<'file> {
	imports: &'file Imports,
	lines: Vec<Line>,
}

struct AdaptorFinder<'file> {
	imports: &'file Imports,
	found: bool,
}

pub(crate) fn breaches(function: &Function) -> Vec<Line> {
	if function.signature_owner.is_trait() {
		return Vec::new();
	}
	let ReturnType::Type(_, returned) = &function.signature.output else {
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

pub(crate) fn alias_breaches(file: &SourceFile) -> Vec<Line> {
	let mut imports = Imports {
		parents: Vec::new(),
		adaptors: HashSet::new(),
	};
	imports.visit_file(file.tree);
	let mut finder = AliasFinder {
		imports: &imports,
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

trait ClosureBound {
	fn is_closure_bound(&self) -> bool;
}

impl ClosureBound for TypeParamBound {
	fn is_closure_bound(&self) -> bool {
		let TypeParamBound::Trait(bound) = self else {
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

trait AdaptorPath {
	fn is_standard_adaptor(&self) -> bool;
}

impl AdaptorPath for [String] {
	fn is_standard_adaptor(&self) -> bool {
		match self {
			[root, module, name] => {
				STANDARD_ROOTS.contains(&root.as_str())
					&& module == ITERATOR_MODULE && ADAPTORS.contains(&name.as_str())
			}
			_ => false,
		}
	}
}

trait AdaptorType {
	fn is_adaptor(&self, imports: &Imports) -> bool;
}

impl AdaptorType for Path {
	fn is_adaptor(&self, imports: &Imports) -> bool {
		let names: Vec<String> = self.segments.iter().map(|segment| segment.ident.to_string()).collect();
		match names.as_slice() {
			[name] => imports.adaptors.contains(name),
			written => written.is_standard_adaptor(),
		}
	}
}

impl Imports {
	fn add(&mut self, imported: &Ident, local: &Ident) {
		let mut path = self.parents.clone();
		path.push(imported.to_string());
		if path.is_standard_adaptor() {
			self.adaptors.insert(local.to_string());
		}
	}
}

impl<'ast> Visit<'ast> for Imports {
	fn visit_use_path(&mut self, path: &'ast UsePath) {
		self.parents.push(path.ident.to_string());
		visit::visit_use_path(self, path);
		self.parents.pop();
	}

	fn visit_use_name(&mut self, name: &'ast UseName) {
		self.add(&name.ident, &name.ident);
	}

	fn visit_use_rename(&mut self, rename: &'ast UseRename) {
		self.add(&rename.ident, &rename.rename);
	}
}

impl AliasFinder<'_> {
	fn check(&mut self, name: &Ident, aliased: &Type) {
		let mut finder = AdaptorFinder {
			imports: self.imports,
			found: false,
		};
		finder.visit_type(aliased);
		if finder.found {
			self.lines.push(Line::from(name.span().start()));
		}
	}
}

impl<'ast> Visit<'ast> for AliasFinder<'_> {
	fn visit_item_type(&mut self, item: &'ast ItemType) {
		self.check(&item.ident, &item.ty);
		visit::visit_item_type(self, item);
	}

	fn visit_impl_item_type(&mut self, item: &'ast ImplItemType) {
		self.check(&item.ident, &item.ty);
		visit::visit_impl_item_type(self, item);
	}
}

impl<'ast> Visit<'ast> for AdaptorFinder<'_> {
	fn visit_path(&mut self, path: &'ast Path) {
		if path.is_adaptor(self.imports) {
			self.found = true;
		}
		visit::visit_path(self, path);
	}
}

#[cfg(test)]
mod tests;
