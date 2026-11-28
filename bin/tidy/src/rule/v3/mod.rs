// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{
	Block, File, Item, ItemMod, Stmt,
	visit::{self, Visit},
};

use crate::rule::SourceFile;

struct Finder {
	lines: Vec<usize>,
}

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	let mut finder = Finder {
		lines: Vec::new(),
	};
	finder.visit_file(file.tree);
	finder.lines
}

fn is_preamble(item: &Item) -> bool {
	match item {
		Item::Use(_) | Item::ExternCrate(_) | Item::Const(_) => true,
		Item::Mod(module) => module.content.is_none(),
		_ => false,
	}
}

impl Finder {
	fn check_items(&mut self, items: &[Item]) {
		let late = items.iter().skip_while(|item| is_preamble(item));
		for item in late {
			let Item::Const(constant) = item else {
				continue;
			};
			self.lines.push(constant.ident.span().start().line);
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
			let Stmt::Item(Item::Const(constant)) = statement else {
				continue;
			};
			self.lines.push(constant.ident.span().start().line);
		}
		visit::visit_block(self, block);
	}
}

#[cfg(test)]
mod tests;
