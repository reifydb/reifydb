// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, name::Name, position::Line};

const BANNED: [&str; 21] = [
	"txn", "ctx", "col", "cols", "buf", "src", "dst", "val", "vals", "msg", "idx", "pos", "ptr", "req", "resp",
	"num", "cnt", "acc", "res", "tmp", "cfg",
];

pub(crate) fn breaches(file: &SourceFile) -> Vec<Line> {
	file.name_lines_where(Name::is_abbreviated)
}

impl Name {
	fn is_abbreviated(&self) -> bool {
		self.words.iter().any(|word| BANNED.contains(&word.as_str()))
	}
}

#[cfg(test)]
mod tests;
