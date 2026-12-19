// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Range, sync::Arc};

use crate::fragment::{Fragment, StatementColumn, StatementLine};

impl Fragment {
	pub fn merge_all(fragments: impl IntoIterator<Item = Fragment>) -> Fragment {
		let mut fragments: Vec<Fragment> = fragments.into_iter().collect();
		assert!(!fragments.is_empty());

		fragments.sort();

		if let Some(merged) = Self::merge_ranges(&fragments) {
			return merged;
		}

		let mut text = String::with_capacity(fragments.iter().map(|f| f.text().len()).sum());
		for fragment in &fragments {
			text.push_str(fragment.text());
		}

		match &fragments[0] {
			Fragment::None => Fragment::None,
			Fragment::Statement {
				line,
				column,
				..
			} => Fragment::statement(text, line.0, column.0),
			Fragment::Internal {
				..
			} => Fragment::Internal {
				text: Arc::from(text),
			},
		}
	}

	fn merge_ranges(fragments: &[Fragment]) -> Option<Fragment> {
		let Fragment::Statement {
			source: shared,
			line,
			column,
			..
		} = &fragments[0]
		else {
			return None;
		};
		let mut first = u32::MAX..0;
		let mut last = 0..0;
		for fragment in fragments {
			let Fragment::Statement {
				source,
				range,
				..
			} = fragment
			else {
				return None;
			};
			if !Arc::ptr_eq(source, shared) {
				return None;
			}
			if range.start < first.start {
				first = range.clone();
			}
			if range.end >= last.end {
				last = range.clone();
			}
		}
		let bytes = shared.as_bytes();
		let quoted = |range: &Range<u32>| {
			let (start, end) = (range.start as usize, range.end as usize);
			start > 0
				&& end < bytes.len() && matches!(bytes[start - 1], b'"' | b'\'')
				&& bytes[end] == bytes[start - 1]
		};
		let mut column = *column;
		let mut start = first.start;
		if quoted(&first) {
			start -= 1;
			column = StatementColumn(column.0.saturating_sub(1));
		}
		let end = if quoted(&last) {
			last.end + 1
		} else {
			last.end
		};
		let (balanced_start, balanced_end) = balance(bytes, start as usize, end as usize);
		let mut line = *line;
		if balanced_start < start as usize {
			let between = &shared[balanced_start..start as usize];
			let newlines = between.matches('\n').count() as u32;
			if newlines == 0 {
				column = StatementColumn(column.0.saturating_sub(between.chars().count() as u32));
			} else {
				line = StatementLine(line.0.saturating_sub(newlines));
				let line_start = shared[..balanced_start].rfind('\n').map_or(0, |newline| newline + 1);
				column = StatementColumn(shared[line_start..balanced_start].chars().count() as u32 + 1);
			}
		}
		Some(Fragment::Statement {
			source: shared.clone(),
			range: balanced_start as u32..balanced_end as u32,
			line,
			column,
		})
	}
}

fn balance(bytes: &[u8], start: usize, end: usize) -> (usize, usize) {
	let mut open = 0usize;
	let mut unopened = 0usize;
	let mut i = start;
	while i < end {
		match bytes[i] {
			b'"' | b'\'' => i = skip_forward(bytes, i),
			b'(' | b'[' | b'{' => open += 1,
			b')' | b']' | b'}' if open > 0 => open -= 1,
			b')' | b']' | b'}' => unopened += 1,
			_ => {}
		}
		i += 1;
	}

	let mut balanced_end = end;
	let mut i = end;
	while open > 0 && i < bytes.len() {
		match bytes[i] {
			b'"' | b'\'' => i = skip_forward(bytes, i),
			b'(' | b'[' | b'{' => open += 1,
			b')' | b']' | b'}' => open -= 1,
			_ => {}
		}
		i += 1;
		if open == 0 {
			balanced_end = i;
		}
	}

	let mut balanced_start = start;
	let mut i = start;
	while unopened > 0 && i > 0 {
		i -= 1;
		match bytes[i] {
			b'"' | b'\'' => i = skip_backward(bytes, i),
			b')' | b']' | b'}' => unopened += 1,
			b'(' | b'[' | b'{' => {
				unopened -= 1;
				if unopened == 0 {
					balanced_start = i;
					if bytes[i] == b'(' {
						while balanced_start > 0
							&& (bytes[balanced_start - 1].is_ascii_alphanumeric()
								|| matches!(bytes[balanced_start - 1], b'_' | b':'))
						{
							balanced_start -= 1;
						}
					}
				}
			}
			_ => {}
		}
	}

	(balanced_start, balanced_end)
}

fn skip_forward(bytes: &[u8], quote: usize) -> usize {
	let mut i = quote + 1;
	while i < bytes.len() && bytes[i] != bytes[quote] {
		i += 1;
	}
	i.min(bytes.len().saturating_sub(1))
}

fn skip_backward(bytes: &[u8], quote: usize) -> usize {
	let mut i = quote;
	while i > 0 {
		i -= 1;
		if bytes[i] == bytes[quote] {
			return i;
		}
	}
	0
}
