// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	name::{Kind, Name},
};

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	file.names.iter().filter(|name| is_single_letter(name)).map(|name| name.line).collect()
}

fn is_single_letter(name: &Name) -> bool {
	if is_exempt(name) {
		return false;
	}
	let core = match name.kind {
		Kind::Module => name.text.as_str(),
		_ => name.text.trim_end_matches(|letter: char| letter.is_ascii_digit()),
	};
	core.trim_matches('_').chars().count() == 1
}

fn is_exempt(name: &Name) -> bool {
	name.index || name.kind == Kind::Generic
}

#[cfg(test)]
mod tests;
