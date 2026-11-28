// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::SourceFile;

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if has_directory(file) {
		return vec![1];
	}
	Vec::new()
}

fn has_directory(file: &SourceFile) -> bool {
	file.path.with_extension("").is_dir()
}

#[cfg(test)]
mod tests;
