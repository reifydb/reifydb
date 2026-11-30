// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, comment::Text, position::Line};

const BANNED: [&str; 1] = ["sql"];
const FREE_PATHS: [&str; 2] = ["sqlite", "rule/p1/"];
const FILE_SUFFIX: &str = ".sql";

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.has_any_path_part(&FREE_PATHS) {
		return Vec::new();
	}
	let mut lines = file.name_lines(&BANNED);
	lines.extend(file.text_lines_where(&BANNED, Text::is_judged));
	lines.sort_unstable();
	lines
}

trait Judged {
	fn is_judged(&self) -> bool;
}

impl Judged for Text {
	fn is_judged(&self) -> bool {
		!self.text.ends_with(FILE_SUFFIX)
	}
}

#[cfg(test)]
mod tests;
