// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name, Shape, Word},
	position::Line,
};

const UNUSED_VERBS: [&str; 2] = ["lookup", "fetch"];
const FIND: &str = "find";
const GET: &str = "get";

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::has_wrong_lookup_verb)
}

impl Word {
	fn is_unused_verb(&self) -> bool {
		UNUSED_VERBS.contains(&self.as_str())
	}
}

impl Name {
	fn has_wrong_lookup_verb(&self) -> bool {
		let is_skipped = self.kind != Kind::Function;
		if is_skipped {
			return false;
		}
		let Some(verb) = self.words.first() else {
			return false;
		};
		if verb.is_unused_verb() {
			return true;
		}
		let is_find = verb.as_str() == FIND;
		if is_find {
			return self.shape != Shape::Option;
		}
		verb.as_str() == GET && self.words.len() > 1 && self.shape == Shape::Option
	}
}

#[cfg(test)]
mod tests;
