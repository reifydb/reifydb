// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod apply;
pub mod changes;
pub mod join;
pub mod lookup;
pub mod window;

use reifydb_model::operator_with::{AggregateWith, DistinctWith, Emit};
use reifydb_rql_plan::error::RqlError;
use reifydb_rql_syntax::{
	ast::ast::{
		query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithValue},
		token::AstToken,
	},
	diagnostic::AstError,
	token::token::{Literal, TokenKind},
};
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{duration::Duration, number::parse::parse_primitive_uint},
};

use crate::{
	duration::{DurationBound, compile_duration},
	plan::logical::Compiler,
};

#[derive(Debug, Clone)]
pub(crate) struct Declared<T> {
	pub value: T,
	pub fragment: Fragment,
}

impl<T: Copy> Declared<T> {
	pub(crate) fn value_of(declared: &Option<Self>) -> Option<T> {
		declared.as_ref().map(|declared| declared.value)
	}
}

impl Compiler {
	pub(crate) fn compile_aggregate_with(with: Option<&AstOperatorWith>) -> Result<AggregateWith, ValueError> {
		reject_every_key(with, "no WITH keys: aggregate takes none")?;
		Ok(AggregateWith {})
	}

	pub(crate) fn compile_distinct_with(with: Option<&AstOperatorWith>) -> Result<DistinctWith, ValueError> {
		reject_every_key(with, "no WITH keys: distinct takes none")?;
		Ok(DistinctWith {})
	}
}

fn reject_every_key(with: Option<&AstOperatorWith>, expected: &str) -> Result<(), ValueError> {
	match with.and_then(|with| with.entries.first()) {
		Some(entry) => Err(unknown_key(entry, expected)),
		None => Ok(()),
	}
}

pub(crate) fn entries<'a>(with: Option<&'a AstOperatorWith>) -> &'a [AstOperatorWithEntry] {
	with.map(|with| with.entries.as_slice()).unwrap_or(&[])
}

pub(crate) fn unknown_key(entry: &AstOperatorWithEntry, expected: &str) -> ValueError {
	AstError::UnexpectedToken {
		expected: expected.to_string(),
		fragment: entry.key.fragment(),
	}
	.into()
}

pub(crate) fn literal<'a>(entry: &'a AstOperatorWithEntry) -> Result<&'a AstToken, ValueError> {
	match &entry.value {
		Some(AstOperatorWithValue::Literal(token)) => Ok(token),
		Some(AstOperatorWithValue::Word(token)) => Err(AstError::UnexpectedToken {
			expected: "a literal value".to_string(),
			fragment: token.fragment.clone(),
		}
		.into()),
		Some(AstOperatorWithValue::Block(_)) | None => Err(AstError::UnexpectedToken {
			expected: "a literal value".to_string(),
			fragment: entry.key.fragment(),
		}
		.into()),
	}
}

pub(crate) fn is_duration(token: &AstToken) -> bool {
	token.kind == TokenKind::Literal(Literal::Duration)
}

pub(crate) fn is_number(token: &AstToken) -> bool {
	token.kind == TokenKind::Literal(Literal::Number)
}

pub(crate) fn bool(entry: &AstOperatorWithEntry) -> Result<bool, ValueError> {
	let token = literal(entry)?;
	literal_boolean(token).ok_or_else(|| {
		AstError::UnexpectedToken {
			expected: "boolean literal 'true' or 'false'".to_string(),
			fragment: token.fragment.to_owned(),
		}
		.into()
	})
}

pub(crate) fn exact_or_default(exact: Option<(bool, &AstOperatorWithEntry)>, emit: Emit) -> Result<bool, ValueError> {
	match exact {
		None => Ok(emit == Emit::Off),
		Some((false, _)) => Ok(false),
		Some((true, _)) if emit == Emit::Off => Ok(true),
		Some((true, entry)) => Err(ValueError::from(TypeError::Ast {
			kind: AstErrorKind::UnexpectedToken {
				expected: "'exact: true' together with 'emit: false'".to_string(),
			},
			message: "exact pins a row's pairing to the right side as of the row's own source, and a re-emit \
				  on a right change replaces that pairing with a later one, so exact needs emit: false"
				.to_string(),
			fragment: entry.key.fragment(),
		})),
	}
}

pub(crate) fn literal_boolean(token: &AstToken) -> Option<bool> {
	match token.kind {
		TokenKind::Literal(Literal::True) => Some(true),
		TokenKind::Literal(Literal::False) => Some(false),
		_ => None,
	}
}

pub(crate) fn declared_duration(
	token: &AstToken,
	key: &str,
	bound: DurationBound,
) -> Result<Declared<Duration>, ValueError> {
	Ok(Declared {
		value: compile_duration(token, bound, key)?,
		fragment: token.fragment.to_owned(),
	})
}

pub(crate) fn declared_slots(token: &AstToken) -> Result<Declared<u64>, ValueError> {
	let count = if is_number(token) {
		parse_primitive_uint::<u64>(token.fragment.to_owned()).ok()
	} else {
		None
	};
	match count {
		Some(value) => Ok(Declared {
			value,
			fragment: token.fragment.to_owned(),
		}),
		None => Err(AstError::UnexpectedToken {
			expected: "number".to_string(),
			fragment: token.fragment.to_owned(),
		}
		.into()),
	}
}

pub(crate) fn reject_immutable_not_smaller_than_drop<T: PartialOrd>(
	immutable: Option<&Declared<T>>,
	drop_span: Option<&Declared<T>>,
) -> Result<(), ValueError> {
	let (Some(immutable), Some(drop_span)) = (immutable, drop_span) else {
		return Ok(());
	};
	if immutable.value < drop_span.value {
		return Ok(());
	}
	Err(RqlError::WindowImmutableNotSmallerThanDrop {
		immutable_value: immutable.fragment.text().to_string(),
		drop_value: drop_span.fragment.text().to_string(),
		fragment: immutable.fragment.clone(),
	}
	.into())
}

#[cfg(test)]
mod tests;
