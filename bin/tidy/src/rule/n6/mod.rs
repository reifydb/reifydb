// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{
		Kind::{Function, Value},
		Name,
		Shape::{Bool, Unwritten},
		Words,
	},
	position::Line,
};

const NEGATIONS: [&str; 3] = ["not", "no", "non"];
const IS: &str = "is";
const NOT: &str = "not";

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::is_negated_boolean)
}

impl Words {
	fn is_negated(&self) -> bool {
		let mut words = self.iter();
		let (Some(first), Some(second)) = (words.next(), words.next()) else {
			return false;
		};
		NEGATIONS.contains(&first.as_str()) || (first.as_str() == IS && second.as_str() == NOT)
	}
}

impl Name {
	fn is_negated_boolean(&self) -> bool {
		self.is_boolean() && self.words.is_negated()
	}

	fn is_boolean(&self) -> bool {
		match (self.kind, self.shape) {
			(Function | Value, Bool) => true,
			(Value, Unwritten) => true,
			_ => false,
		}
	}
}

#[cfg(test)]
mod tests;
