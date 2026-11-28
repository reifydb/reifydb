// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::SourceFile;

const LINES_MAX: usize = 500;

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if is_exempt(file) {
		return Vec::new();
	}
	vec![LINES_MAX + 1]
}

fn is_exempt(file: &SourceFile) -> bool {
	file.is_test_file() || file.text.lines().count() <= LINES_MAX
}

#[cfg(test)]
mod tests;
