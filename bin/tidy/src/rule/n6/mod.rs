// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name, Shape},
};

const NEGATIONS: [&str; 3] = ["not", "no", "non"];
const IS: &str = "is";
const NOT: &str = "not";

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	file.names.iter().filter(|name| breaks(name)).map(|name| name.line).collect()
}

fn breaks(name: &Name) -> bool {
	is_boolean(name) && is_negated(&name.words)
}

fn is_boolean(name: &Name) -> bool {
	match (name.kind, name.shape) {
		(Kind::Function | Kind::Value, Shape::Bool) => true,
		(Kind::Value, Shape::Unwritten) => true,
		_ => false,
	}
}

fn is_negated(words: &[String]) -> bool {
	let [first, second, ..] = words else {
		return false;
	};
	NEGATIONS.contains(&first.as_str()) || (first == IS && second == NOT)
}

#[cfg(test)]
mod tests;
