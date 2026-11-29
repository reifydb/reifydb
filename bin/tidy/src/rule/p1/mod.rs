// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, position::Line};

const BANNED: [&str; 1] = ["sql"];
const FREE_PATHS: [&str; 2] = ["sqlite", "rule/p1/"];

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.has_any_path_part(&FREE_PATHS) {
		return Vec::new();
	}
	let mut lines = file.name_lines(&BANNED);
	lines.extend(file.text_lines(&BANNED));
	lines.sort_unstable();
	lines
}

#[cfg(test)]
mod tests;
