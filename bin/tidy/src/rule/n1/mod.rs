// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::rule::{SourceFile, name::Name};

const BANNED: [&str; 21] = [
	"txn", "ctx", "col", "cols", "buf", "src", "dst", "val", "vals", "msg", "idx", "pos", "ptr", "req", "resp",
	"num", "cnt", "acc", "res", "tmp", "cfg",
];

pub(crate) fn breaches(file: &SourceFile) -> Vec<usize> {
	file.names.iter().filter(|name| is_abbreviated(name)).map(|name| name.line).collect()
}

fn is_abbreviated(name: &Name) -> bool {
	name.words.iter().any(|word| BANNED.contains(&word.as_str()))
}

#[cfg(test)]
mod tests;
