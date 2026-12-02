// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::row::Ttl;
use reifydb_rql_frontend::{ast::ast::create_object::AstTtl, diagnostic::AstError};
use reifydb_value::error::ValueError;

use crate::{
	duration::{DurationBound, compile_duration},
	plan::logical::Compiler,
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_ttl(ast: AstTtl<'bump>) -> Result<Ttl, ValueError> {
		let duration = compile_duration(&ast.duration, DurationBound::Positive, "a TTL")?;

		if let Some(token) = &ast.anchor {
			return Err(AstError::UnexpectedToken {
				expected: "no 'on' clause: a TTL expires on the row's own last write".to_string(),
				fragment: token.fragment.to_owned(),
			}
			.into());
		}

		Ok(Ttl {
			duration,
		})
	}
}

#[cfg(test)]
mod tests;
