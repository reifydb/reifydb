// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
//
// This file includes and modifies code from the async-graphql project (https://github.com/async-graphql/async-graphql),
// async-graphql-parser 7.2.1, src/parse/utils.rs,
// originally licensed under the MIT License or the Apache License, Version 2.0.
// Original authors:
//   sunli, Koxiaet
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use std::{iter::from_fn, str::Chars};

pub(crate) fn block_string_value(raw: &str) -> String {
	let raw = raw.replace("\\\"\"\"", "\"\"\"").replace("\r\n", "\n");
	let lines: Vec<&str> = raw.split(['\r', '\n']).collect();
	let indent_of = |line: &str| line.find(|character| character != '\t' && character != ' ');

	let common_indent = lines.iter().skip(1).filter_map(|line| indent_of(line)).min().unwrap_or(0);
	let first = lines.iter().position(|line| indent_of(line).is_some()).unwrap_or(lines.len());
	let end = lines.iter().rposition(|line| indent_of(line).is_some()).map_or(first, |last| last + 1);

	lines[first..end]
		.iter()
		.enumerate()
		.map(|(index, line)| {
			if first + index == 0 {
				line
			} else {
				line.get(common_indent..).unwrap_or("")
			}
		})
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn string_value(raw: &str) -> Option<String> {
	let mut characters = raw.chars();
	from_fn(|| {
		Some(match characters.next()? {
			'\\' => escape(&mut characters),
			other => Some(other),
		})
	})
	.collect()
}

fn escape(characters: &mut Chars<'_>) -> Option<char> {
	Some(match characters.next()? {
		same @ ('"' | '\\' | '/') => same,
		'b' => '\u{8}',
		'f' => '\u{c}',
		'n' => '\n',
		'r' => '\r',
		't' => '\t',
		'u' => match characters.as_str().strip_prefix('{') {
			Some(rest) => {
				let (digits, rest) = rest.split_once('}')?;
				*characters = rest.chars();
				braced(digits)?
			}
			None => {
				let high = unit(characters)?;
				if (0xD800..0xDC00).contains(&high) {
					*characters = characters.as_str().strip_prefix("\\u")?.chars();
					let low = unit(characters)?.checked_sub(0xDC00).filter(|low| *low < 0x400)?;
					char::from_u32(0x10000 + ((high - 0xD800) << 10) + low)?
				} else {
					char::from_u32(high)?
				}
			}
		},
		_ => return None,
	})
}

fn braced(digits: &str) -> Option<char> {
	if digits.is_empty() {
		return None;
	}
	let code = digits
		.chars()
		.try_fold(0u32, |code, digit| Some(code.saturating_mul(16).saturating_add(digit.to_digit(16)?)))?;
	char::from_u32(code)
}

fn unit(characters: &mut Chars<'_>) -> Option<u32> {
	(0..4).try_fold(0, |unit, _| Some(unit * 16 + characters.next()?.to_digit(16)?))
}
