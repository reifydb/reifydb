// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Block, File, Item,
	Item::{Const, ExternCrate, Mod, Use},
	ItemMod, Stmt,
	visit::{self, Visit},
};

use crate::rule::{SourceFile, position::Line};

struct Finder {
	lines: Vec<Line>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

trait Preamble {
	fn is_preamble(&self) -> bool;
}

impl Preamble for Item {
	fn is_preamble(&self) -> bool {
		match self {
			Use(_) | ExternCrate(_) | Const(_) => true,
			Mod(module) => module.content.is_none(),
			_ => false,
		}
	}
}

impl<T> Preamble for &T
where
	T: Preamble,
{
	fn is_preamble(&self) -> bool {
		(**self).is_preamble()
	}
}

impl Finder {
	fn check_items(&mut self, items: &[Item]) {
		let late = items.iter().skip_while(Preamble::is_preamble);
		for item in late {
			let Const(constant) = item else {
				continue;
			};
			self.lines.push(Line::from(constant.ident.span().start()));
		}
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_file(&mut self, file: &'ast File) {
		self.check_items(&file.items);
		visit::visit_file(self, file);
	}

	fn visit_item_mod(&mut self, module: &'ast ItemMod) {
		if let Some((_, items)) = &module.content {
			self.check_items(items);
		}
		visit::visit_item_mod(self, module);
	}

	fn visit_block(&mut self, block: &'ast Block) {
		for statement in &block.stmts {
			let Stmt::Item(Const(constant)) = statement else {
				continue;
			};
			self.lines.push(Line::from(constant.ident.span().start()));
		}
		visit::visit_block(self, block);
	}
}

#[cfg(test)]
mod tests;
