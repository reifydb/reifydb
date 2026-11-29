// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{VisRestricted, visit::Visit};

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

trait Reach {
	fn is_crate_wide(&self) -> bool;
}

impl Reach for VisRestricted {
	fn is_crate_wide(&self) -> bool {
		self.in_token.is_none() && self.path.is_ident("crate")
	}
}

impl<'ast> Visit<'ast> for Finder {
	fn visit_vis_restricted(&mut self, restricted: &'ast VisRestricted) {
		if restricted.is_crate_wide() {
			return;
		}
		self.lines.push(Line::from(restricted.pub_token.span.start()));
	}
}

#[cfg(test)]
mod tests;
