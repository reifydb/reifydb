// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) fn edit_distance(left: &str, right: &str) -> usize {
	let right: Vec<char> = right.chars().collect();
	let mut row: Vec<usize> = (0..=right.len()).collect();
	for (left_index, left_char) in left.chars().enumerate() {
		let mut diagonal = row[0];
		row[0] = left_index + 1;
		for (right_index, right_char) in right.iter().enumerate() {
			let above = row[right_index + 1];
			let replaced = diagonal + usize::from(left_char != *right_char);
			row[right_index + 1] = replaced.min(above + 1).min(row[right_index] + 1);
			diagonal = above;
		}
	}
	row[right.len()]
}
