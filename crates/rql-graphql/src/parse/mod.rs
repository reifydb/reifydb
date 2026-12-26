// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
mod parser;
mod string;
mod token;

use crate::{
	document::Document,
	parse::{error::ParseError, parser::Parser},
};

pub fn parse_document(text: &str) -> Result<Document, ParseError> {
	Parser::new(text)?.document()
}
