// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name},
};

const QUALIFIERS: [&str; 3] = ["max", "min", "default"];

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	file.names.iter().filter(|name| breaks(name)).map(|name| name.line).collect()
}

fn breaks(name: &Name) -> bool {
	if !matches!(name.kind, Kind::Function | Kind::Value) || name.words.len() == 1 {
		return false;
	}
	name.words.first().is_some_and(|qualifier| QUALIFIERS.contains(&qualifier.as_str()))
}

#[cfg(test)]
mod tests;
