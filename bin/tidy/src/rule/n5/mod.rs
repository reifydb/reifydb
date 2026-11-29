// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name, Word},
	position::Line,
};

const MAKE: &str = "make";
const NEW: &str = "new";

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::has_vague_making_verb)
}

impl Name {
	fn has_vague_making_verb(&self) -> bool {
		let is_skipped = self.kind != Kind::Function;
		if is_skipped {
			return false;
		}
		let Some(verb) = self.words.first().map(Word::as_str) else {
			return false;
		};
		verb == MAKE || (verb == NEW && self.words.len() > 1)
	}
}

#[cfg(test)]
mod tests;
