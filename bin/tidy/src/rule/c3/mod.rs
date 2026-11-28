// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, comment::Scan};

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	if !file.is_test_file() {
		return Vec::new();
	}
	let runs = file.scan.runs(Scan::is_license);
	runs.iter().filter(|run| run.last_line > run.line).map(|run| run.line).collect()
}

#[cfg(test)]
mod tests;
