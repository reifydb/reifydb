// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{Field, ItemStruct, Visibility, visit::Visit};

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

trait Member {
	fn is_private(&self) -> bool;
	fn is_open(&self) -> bool;
}

impl Member for Field {
	fn is_private(&self) -> bool {
		matches!(self.vis, Visibility::Inherited)
	}

	fn is_open(&self) -> bool {
		!self.is_private()
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_item_struct(&mut self, item: &'ast ItemStruct) {
		let has_private = item.fields.iter().any(Member::is_private);
		let has_open = item.fields.iter().any(Member::is_open);
		let is_mixed = has_private && has_open;
		if is_mixed {
			self.lines.push(Line::from(item.ident.span().start()));
		}
	}
}

#[cfg(test)]
mod tests;
