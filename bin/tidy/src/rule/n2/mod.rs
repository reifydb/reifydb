// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Kind::Module, Name},
	position::Line,
};

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::is_single_letter)
}

impl Name {
	fn is_single_letter(&self) -> bool {
		if self.allows_single_letter() {
			return false;
		}
		let core = match self.kind {
			Module => self.text.as_str(),
			_ => self.text.trim_end_matches(|letter: char| letter.is_ascii_digit()),
		};
		core.trim_matches('_').chars().count() == 1
	}

	fn allows_single_letter(&self) -> bool {
		self.index || self.kind == Kind::Generic
	}
}

#[cfg(test)]
mod tests;
