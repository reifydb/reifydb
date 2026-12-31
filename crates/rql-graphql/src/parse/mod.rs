// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
pub mod fragment;
mod parser;
mod string;
mod token;

use crate::{
	document::Document,
	parse::{error::ParseError, parser::Parser},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseLimits {
	pub depth_max: usize,
}

impl Default for ParseLimits {
	fn default() -> Self {
		Self {
			depth_max: 128,
		}
	}
}

pub fn parse_document(text: &str, limits: ParseLimits) -> Result<Document, ParseError> {
	Parser::new(text, limits)?.document()
}
