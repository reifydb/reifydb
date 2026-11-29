// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, name::Name, position::Line};

const QUALIFIERS: [&str; 3] = ["max", "min", "default"];

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::starts_with_qualifier)
}

impl Name {
	fn starts_with_qualifier(&self) -> bool {
		if self.is_single_word_or_type() {
			return false;
		}
		self.words.first().is_some_and(|qualifier| QUALIFIERS.contains(&qualifier.as_str()))
	}
}

#[cfg(test)]
mod tests;
