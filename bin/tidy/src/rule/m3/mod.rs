// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, position::Line};

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.has_directory() {
		return vec![Line::new(1)];
	}
	Vec::new()
}

impl SourceFile<'_> {
	fn has_directory(&self) -> bool {
		self.path.with_extension("").is_dir()
	}
}

#[cfg(test)]
mod tests;
