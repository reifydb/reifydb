// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::{
	ast::ast::token::AstToken,
	token::token::{Literal, TokenKind},
};
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{duration::Duration, temporal::parse::duration::parse_duration},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DurationBound {
	Positive,
	AllowZero,
}

pub(crate) fn compile_duration(token: &AstToken, bound: DurationBound, context: &str) -> Result<Duration, ValueError> {
	if token.kind != TokenKind::Literal(Literal::Duration) {
		return Err(invalid_option(
			&token.fragment,
			&format!("a bare duration literal such as `2h` for {}", context),
		));
	}

	let duration = parse_duration(token.fragment.to_owned())?;

	if duration.is_negative() || (bound == DurationBound::Positive && duration.is_zero()) {
		let expected = match bound {
			DurationBound::Positive => format!("a positive duration for {}", context),
			DurationBound::AllowZero => format!("a non-negative duration for {}", context),
		};
		return Err(invalid_option(&token.fragment, &expected));
	}

	Ok(duration)
}

pub(crate) fn invalid_option(fragment: &Fragment, expected: &str) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: expected.to_string(),
		},
		message: format!("expected {}, found `{}`", expected, fragment.text()),
		fragment: fragment.clone(),
	})
}
