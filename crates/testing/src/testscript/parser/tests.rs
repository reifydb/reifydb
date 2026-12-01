// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

pub(crate) fn parse_command(input: &str) -> Result<Command, ParseError> {
	let mut parser = Parser::new(input);
	parser.parse_command()
}
