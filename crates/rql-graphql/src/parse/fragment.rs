// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::fragment::{Fragment, StatementColumn, StatementLine};

use crate::{
	document::position::Pos,
	parse::token::{step, word_length},
};

pub fn fragment_at(text: &str, pos: Pos) -> Fragment {
	let start = byte_at(text, pos);
	let end = start + word_length(&text[start..]);
	Fragment::Statement {
		source: Arc::from(text),
		range: start as u32..end as u32,
		line: StatementLine(pos.line as u32),
		column: StatementColumn(pos.column as u32),
	}
}

fn byte_at(text: &str, pos: Pos) -> usize {
	let mut at = Pos {
		line: 1,
		column: 1,
	};
	let mut characters = text.char_indices().peekable();
	while let Some((byte, character)) = characters.next() {
		if at == pos {
			return byte;
		}
		step(&mut at, character, characters.peek().map(|(_, next)| *next));
	}
	text.len()
}
