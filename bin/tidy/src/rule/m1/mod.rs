// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, position::Line};

const LINES_MAX: usize = 500;

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_short_enough() {
		return Vec::new();
	}
	vec![Line::new(LINES_MAX + 1)]
}

impl SourceFile<'_> {
	fn is_short_enough(&self) -> bool {
		self.is_test_file() || self.text.lines().count() <= LINES_MAX
	}
}

#[cfg(test)]
mod tests;
