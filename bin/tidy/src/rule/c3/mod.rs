// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{
	SourceFile,
	comment::{Run, Scan},
	position::Line,
};

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	if file.is_source_file() {
		return Vec::new();
	}
	let runs = file.scan.runs(Scan::is_license);
	runs.into_iter().filter(Run::is_multiline).map(|run| run.line).collect()
}

#[cfg(test)]
mod tests;
