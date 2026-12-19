// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::{ast::ast::AstStatement, token::tokenize};

#[allow(clippy::module_inception)]
pub mod ast;
pub mod identifier;
pub(crate) mod parse;

#[instrument(name = "rql::parse", level = "trace", skip(source))]
pub fn parse(source: &Arc<str>) -> Result<Vec<AstStatement>, ValueError> {
	let tokens = tokenize(Arc::clone(source))?;
	parse::parse(tokens)
}
