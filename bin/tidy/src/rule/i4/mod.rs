// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet};

use proc_macro2::Ident;
use syn::{
	ExprPath, ExprStruct, ItemImpl, ItemUse, Pat,
	Pat::{Struct, TupleStruct},
	Path, Type, TypePath, UseGroup, UsePath, UseTree,
	UseTree::{Glob, Group, Name, Rename},
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line, syntax::Named};

const OWNER_SELF: &str = "Self";

struct Owners {
	by_variant: BTreeMap<String, BTreeSet<String>>,
	imported: BTreeSet<String>,
	others: BTreeSet<String>,
	impl_owner: Option<String>,
}

struct Finder<'owners> {
	owners: &'owners Owners,
	lines: Vec<Line>,
}

struct Variant<'path> {
	owner: &'path Ident,
	name: &'path Ident,
}

struct Import<'tree> {
	owner: &'tree Ident,
	name: &'tree Ident,
	local: &'tree Ident,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut owners = Owners {
		by_variant: BTreeMap::new(),
		imported: BTreeSet::new(),
		others: BTreeSet::new(),
		impl_owner: None,
	};
	owners.visit_file(file.tree);
	let mut finder = Finder {
		owners: &owners,
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

trait Casing {
	fn is_variant_name(&self) -> bool;
	fn is_owner_name(&self) -> bool;
}

impl Casing for Ident {
	fn is_variant_name(&self) -> bool {
		let name = self.to_string();
		let starts_upper = name.starts_with(char::is_uppercase);
		let has_lower = name.chars().any(char::is_lowercase);
		let is_single = name.len() == 1;
		starts_upper && (has_lower || is_single)
	}

	fn is_owner_name(&self) -> bool {
		self.is_named(OWNER_SELF) || self.to_string().starts_with(char::is_uppercase)
	}
}

trait OwnerSet {
	fn is_shared(&self) -> bool;
}

impl OwnerSet for BTreeSet<String> {
	fn is_shared(&self) -> bool {
		self.len() > 1
	}
}

trait VariantPath {
	fn variant(&self) -> Option<Variant<'_>>;
	fn bare_name(&self) -> Option<&Ident>;
	fn has_owner(&self) -> bool;
}

impl VariantPath for Path {
	fn variant(&self) -> Option<Variant<'_>> {
		let mut segments = self.segments.iter().rev();
		let name = &segments.next()?.ident;
		let owner = &segments.next()?.ident;
		let shaped = name.is_variant_name() && owner.is_owner_name();
		shaped.then_some(Variant {
			owner,
			name,
		})
	}

	fn bare_name(&self) -> Option<&Ident> {
		match self.segments.len() {
			1 => self.segments.first().map(|segment| &segment.ident),
			_ => None,
		}
	}

	fn has_owner(&self) -> bool {
		self.variant().is_some()
	}
}

trait PatternPath {
	fn qualified_path(&self) -> Option<&Path>;
}

impl PatternPath for Pat {
	fn qualified_path(&self) -> Option<&Path> {
		match self {
			Pat::Path(pattern) if pattern.qself.is_none() => Some(&pattern.path),
			TupleStruct(pattern) if pattern.qself.is_none() => Some(&pattern.path),
			Struct(pattern) if pattern.qself.is_none() => Some(&pattern.path),
			_ => None,
		}
	}
}

trait ImplOwner {
	fn owner_name(&self) -> Option<String>;
}

impl ImplOwner for ItemImpl {
	fn owner_name(&self) -> Option<String> {
		let Type::Path(owner) = self.self_ty.as_ref() else {
			return None;
		};
		owner.path.segments.last().map(|segment| segment.ident.to_string())
	}
}

impl Import<'_> {
	fn is_variant(&self) -> bool {
		self.owner.is_owner_name() && self.name.is_variant_name()
	}
}

impl Owners {
	fn add(&mut self, owner: &Ident, name: &Ident) {
		let owner = match owner.is_named(OWNER_SELF) {
			true => self.impl_owner.clone().unwrap_or_else(|| OWNER_SELF.to_string()),
			false => owner.to_string(),
		};
		self.by_variant.entry(name.to_string()).or_default().insert(owner);
	}

	fn add_path(&mut self, path: &Path) {
		let Some(variant) = path.variant() else {
			return;
		};
		self.add(variant.owner, variant.name);
	}

	fn add_use(&mut self, tree: &UseTree, parent: Option<&Ident>) {
		match tree {
			UseTree::Path(path) => self.add_use_path(path),
			Name(name) => self.add_import(parent, &name.ident, &name.ident),
			Rename(rename) => self.add_import(parent, &rename.ident, &rename.rename),
			Group(group) => self.add_group(group, parent),
			Glob(_) => (),
		}
	}

	fn add_use_path(&mut self, path: &UsePath) {
		let parent = Some(&path.ident);
		self.add_use(&path.tree, parent);
	}

	fn add_group(&mut self, group: &UseGroup, parent: Option<&Ident>) {
		for item in &group.items {
			self.add_use(item, parent);
		}
	}

	fn add_import(&mut self, parent: Option<&Ident>, name: &Ident, local: &Ident) {
		let Some(owner) = parent else {
			return;
		};
		let import = Import {
			owner,
			name,
			local,
		};
		match import.is_variant() {
			true => self.add_variant_import(&import),
			false => self.add_other(local),
		}
	}

	fn add_type(&mut self, path: &Path) {
		if path.has_owner() {
			return;
		}
		let Some(last) = path.segments.last() else {
			return;
		};
		self.add_other(&last.ident);
	}

	fn add_other(&mut self, name: &Ident) {
		self.others.insert(name.to_string());
	}

	fn add_variant_import(&mut self, import: &Import) {
		self.add(import.owner, import.name);
		let local = import.local.to_string();
		self.imported.insert(local);
	}

	fn is_shared(&self, name: &Ident) -> bool {
		let name = name.to_string();
		let is_other = self.others.contains(&name);
		is_other || self.by_variant.get(&name).is_some_and(OwnerSet::is_shared)
	}

	fn is_imported(&self, name: &Ident) -> bool {
		self.imported.contains(&name.to_string())
	}
}

impl<'ast> Visit<'ast> for Owners {
	fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
		let outer = self.impl_owner.take();
		self.impl_owner = item.owner_name();
		visit::visit_item_impl(self, item);
		self.impl_owner = outer;
	}

	fn visit_item_use(&mut self, item: &'ast ItemUse) {
		self.add_use(&item.tree, None);
	}

	fn visit_expr_path(&mut self, path: &'ast ExprPath) {
		if path.qself.is_none() {
			self.add_path(&path.path);
		}
	}

	fn visit_expr_struct(&mut self, item: &'ast ExprStruct) {
		self.add_path(&item.path);
		visit::visit_expr_struct(self, item);
	}

	fn visit_pat(&mut self, pattern: &'ast Pat) {
		if let Some(path) = pattern.qualified_path() {
			self.add_path(path);
		}
		visit::visit_pat(self, pattern);
	}

	fn visit_type_path(&mut self, path: &'ast TypePath) {
		if path.qself.is_none() {
			self.add_type(&path.path);
		}
		visit::visit_type_path(self, path);
	}
}

impl Finder<'_> {
	fn check_pattern(&mut self, pattern: &Pat) {
		let Some(path) = pattern.qualified_path() else {
			return;
		};
		let Some(variant) = path.variant() else {
			return;
		};
		if self.owners.is_shared(variant.name) {
			return;
		}
		self.report(variant.name);
	}

	fn check_bare(&mut self, path: &Path) {
		let Some(name) = path.bare_name() else {
			return;
		};
		if self.owners.is_imported(name) {
			self.report(name);
		}
	}

	fn report(&mut self, name: &Ident) {
		self.lines.push(Line::from(name.span().start()));
	}
}

impl<'ast> Visit<'ast> for Finder<'_> {
	fn visit_pat(&mut self, pattern: &'ast Pat) {
		self.check_pattern(pattern);
		visit::visit_pat(self, pattern);
	}

	fn visit_expr_path(&mut self, path: &'ast ExprPath) {
		if path.qself.is_none() {
			self.check_bare(&path.path);
		}
		visit::visit_expr_path(self, path);
	}

	fn visit_expr_struct(&mut self, item: &'ast ExprStruct) {
		self.check_bare(&item.path);
		visit::visit_expr_struct(self, item);
	}
}

#[cfg(test)]
mod tests;
