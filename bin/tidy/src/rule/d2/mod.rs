// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{Field, ItemStruct, Visibility, visit::Visit};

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

fn is_private(field: &Field) -> bool {
	matches!(field.vis, Visibility::Inherited)
}

fn is_open(field: &Field) -> bool {
	!is_private(field)
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
		let has_private = item.fields.iter().any(is_private);
		let has_open = item.fields.iter().any(is_open);
		let is_mixed = has_private && has_open;
		if is_mixed {
			self.lines.push(item.ident.span().start().line);
		}
	}
}

#[cfg(test)]
mod tests;
