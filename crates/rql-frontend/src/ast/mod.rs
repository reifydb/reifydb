// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{ast::ast::AstStatement, token::tokenize};

#[allow(clippy::module_inception)]
pub mod ast;
pub mod identifier;
pub(crate) mod parse;

#[instrument(name = "rql::parse", level = "trace", skip(bump, source))]
pub fn parse_str<'b>(bump: &'b Bump, source: &'b Arc<str>) -> Result<Vec<AstStatement<'b>>, ValueError> {
	let tokens = tokenize(bump, source)?;
	let statements = parse::parse(bump, source, tokens.into_iter().collect())?;
	Ok(statements)
}
