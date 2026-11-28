// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name, Shape},
};

const UNUSED_VERBS: [&str; 2] = ["lookup", "fetch"];
const FIND: &str = "find";
const GET: &str = "get";

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	file.names.iter().filter(|name| breaks(name)).map(|name| name.line).collect()
}

fn breaks(name: &Name) -> bool {
	let is_skipped = name.kind != Kind::Function;
	if is_skipped {
		return false;
	}
	let Some(verb) = name.words.first() else {
		return false;
	};
	if is_unused_verb(verb) {
		return true;
	}
	let is_find = verb == FIND;
	if is_find {
		return name.shape != Shape::Option;
	}
	verb == GET && name.words.len() > 1 && name.shape == Shape::Option
}

fn is_unused_verb(verb: &str) -> bool {
	UNUSED_VERBS.contains(&verb)
}

#[cfg(test)]
mod tests;
