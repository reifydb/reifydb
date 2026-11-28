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
	if name.kind != Kind::Function {
		return false;
	}
	let Some(verb) = name.words.first() else {
		return false;
	};
	if UNUSED_VERBS.contains(&verb.as_str()) {
		return true;
	}
	if verb == FIND {
		return name.shape != Shape::Option;
	}
	verb == GET && name.words.len() > 1 && name.shape == Shape::Option
}

#[cfg(test)]
mod tests;
