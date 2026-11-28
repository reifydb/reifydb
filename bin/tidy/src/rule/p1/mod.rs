// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::SourceFile;

const BANNED: [&str; 1] = ["sql"];
const FREE_PATHS: [&str; 2] = ["sqlite", "rule/p1/"];

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if is_free(file) {
		return Vec::new();
	}
	let mut lines = file.name_lines(&BANNED);
	lines.extend(file.text_lines(&BANNED));
	lines.sort_unstable();
	lines
}

fn is_free(file: &SourceFile) -> bool {
	FREE_PATHS.iter().any(|part| file.has_path_part(part))
}

#[cfg(test)]
mod tests;
