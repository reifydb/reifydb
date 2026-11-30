// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Write;

pub fn values_placeholders(rows: usize, cols: usize) -> String {
	let mut sql = String::with_capacity(rows * (cols * 2 + 2));
	let mut n = 1usize;
	for r in 0..rows {
		if r > 0 {
			sql.push(',');
		}
		sql.push('(');
		for c in 0..cols {
			if c > 0 {
				sql.push(',');
			}
			write!(sql, "?{n}").unwrap();
			n += 1;
		}
		sql.push(')');
	}
	sql
}

#[cfg(test)]
mod tests;
