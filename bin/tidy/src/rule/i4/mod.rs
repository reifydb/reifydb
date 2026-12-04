// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::Ident;
use syn::{
	ExprPath, ExprStruct, ItemUse, PatStruct, PatTupleStruct, Path, UseGlob, UseGroup, UsePath, UseTree,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line, syntax::Named};

const OWNER_SELF: &str = "Self";

struct Finder {
	lines: Vec<Line>,
}

struct Import<'tree> {
	owner: &'tree Ident,
	name: &'tree Ident,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut finder = Finder {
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
		self.to_string().starts_with(char::is_uppercase)
	}
}

trait SelfPath {
	fn self_variant(&self) -> Option<&Ident>;
}

impl SelfPath for Path {
	fn self_variant(&self) -> Option<&Ident> {
		let mut segments = self.segments.iter();
		let owner = &segments.next()?.ident;
		let name = &segments.next()?.ident;
		let is_last = segments.next().is_none();
		let shaped = owner.is_named(OWNER_SELF) && name.is_variant_name() && is_last;
		shaped.then_some(name)
	}
}

impl Import<'_> {
	fn is_variant(&self) -> bool {
		self.owner.is_owner_name() && self.name.is_variant_name()
	}
}

impl Finder {
	fn check_use(&mut self, tree: &UseTree, parent: Option<&Ident>) {
		match tree {
			UseTree::Path(path) => self.check_use_path(path),
			UseTree::Name(name) => self.check_import(parent, &name.ident),
			UseTree::Rename(rename) => self.check_import(parent, &rename.ident),
			UseTree::Group(group) => self.check_group(group, parent),
			UseTree::Glob(glob) => self.check_glob(glob, parent),
		}
	}

	fn check_use_path(&mut self, path: &UsePath) {
		let parent = Some(&path.ident);
		self.check_use(&path.tree, parent);
	}

	fn check_group(&mut self, group: &UseGroup, parent: Option<&Ident>) {
		for item in &group.items {
			self.check_use(item, parent);
		}
	}

	fn check_import(&mut self, parent: Option<&Ident>, name: &Ident) {
		let Some(owner) = parent else {
			return;
		};
		let import = Import {
			owner,
			name,
		};
		if import.is_variant() {
			self.report(name);
		}
	}

	fn check_glob(&mut self, _: &UseGlob, parent: Option<&Ident>) {
		let Some(owner) = parent else {
			return;
		};
		if owner.is_owner_name() {
			self.report(owner);
		}
	}

	fn check_self(&mut self, path: &Path) {
		let Some(name) = path.self_variant() else {
			return;
		};
		self.report(name);
	}

	fn report(&mut self, name: &Ident) {
		self.lines.push(Line::from(name.span().start()));
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_use(&mut self, item: &'ast ItemUse) {
		self.check_use(&item.tree, None);
	}

	fn visit_expr_path(&mut self, path: &'ast ExprPath) {
		if path.qself.is_none() {
			self.check_self(&path.path);
		}
		visit::visit_expr_path(self, path);
	}

	fn visit_expr_struct(&mut self, item: &'ast ExprStruct) {
		self.check_self(&item.path);
		visit::visit_expr_struct(self, item);
	}

	fn visit_pat_tuple_struct(&mut self, pattern: &'ast PatTupleStruct) {
		if pattern.qself.is_none() {
			self.check_self(&pattern.path);
		}
		visit::visit_pat_tuple_struct(self, pattern);
	}

	fn visit_pat_struct(&mut self, pattern: &'ast PatStruct) {
		if pattern.qself.is_none() {
			self.check_self(&pattern.path);
		}
		visit::visit_pat_struct(self, pattern);
	}
}

#[cfg(test)]
mod tests;
