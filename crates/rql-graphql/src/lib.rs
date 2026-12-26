// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod compiler;
pub mod document;
pub mod parse;

use thiserror::Error;

use crate::{compiler::compiler::CompilerError, parse::error::ParseError};

#[derive(Error, Debug)]
pub enum RqlGraphqlError {
	#[error("Parse error: {0}")]
	Parse(#[from] ParseError),
	#[error("Compiler error: {0}")]
	Compiler(#[from] CompilerError),
}
