// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::token::keyword::is_keyword;

pub const RESERVED_WORDS: &[&str] = &["and", "or", "not", "xor", "as", "true", "false", "none"];

pub fn is_reserved_word(word: &str) -> bool {
	is_keyword(word) || RESERVED_WORDS.iter().any(|reserved| reserved.eq_ignore_ascii_case(word))
}
