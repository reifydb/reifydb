// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name},
};

const MAKE: &str = "make";
const NEW: &str = "new";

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
	verb == MAKE || (verb == NEW && name.words.len() > 1)
}

#[cfg(test)]
mod tests;
