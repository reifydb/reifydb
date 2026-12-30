// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod print;

use reifydb_model::{
	operator_with::{Emit, JoinWith},
	row::{JoinPick, JoinSpans},
	sort::{SortDirection, SortKey},
};
use reifydb_rql_plan::logical::PlanTarget;
use reifydb_rql_syntax::{
	ast::{
		ast::{
			query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithKey, AstOperatorWithValue},
			token::AstToken,
		},
		identifier::MaybeQualifiedColumnObject,
	},
	diagnostic::AstError,
	token::{keyword::Keyword, token::TokenKind},
};
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::datetime::TIME_COLUMN_NAME,
};

use crate::{
	duration::{DurationBound, compile_duration},
	plan::logical::{
		Compiler,
		operator_with::{bool, entries, exact_or_default, literal, literal_boolean, unknown_key},
	},
};

const JOIN_WITH_KEYS: &str = "drop, forget, emit, exact, latest, or earliest";

fn compile_join_emit(entry: &AstOperatorWithEntry) -> Result<Emit, ValueError> {
	let token = literal(entry)?;
	literal_boolean(token).map(Emit::from).ok_or_else(|| {
		AstError::UnexpectedToken {
			expected: "'true' or 'false'; a duration is only supported on lookup".to_string(),
			fragment: token.fragment.to_owned(),
		}
		.into()
	})
}

impl Compiler {
	pub(crate) fn compile_join_with(
		with: Option<&AstOperatorWith>,
		alias: &Fragment,
		target: PlanTarget,
	) -> Result<JoinWith, ValueError> {
		let mut join = JoinWith::default();
		let mut picked = false;
		let mut column_pick = None;
		let mut exact = None;
		let mut forget_key = None;
		for entry in entries(with) {
			match entry.key.word() {
				Some("drop") => join.drop = Some(compile_join_spans(entry)?),
				Some("forget") => {
					join.forget = Some(compile_join_spans(entry)?);
					forget_key = Some(entry.key.fragment());
				}
				Some("emit") => join.emit = compile_join_emit(entry)?,
				Some("exact") => exact = Some((bool(entry)?, entry)),
				Some(keyword @ ("latest" | "earliest")) => {
					if picked {
						return Err(unknown_key(entry, "one of 'latest' or 'earliest'"));
					}
					picked = true;
					let direction = match keyword {
						"latest" => SortDirection::Desc,
						_ => SortDirection::Asc,
					};
					if matches!(&entry.value, Some(AstOperatorWithValue::Block(columns)) if !columns.is_empty())
					{
						column_pick = Some(entry);
					}
					join.pick = compile_join_pick(entry, direction, alias)?;
				}
				_ => return Err(unknown_key(entry, JOIN_WITH_KEYS)),
			}
		}
		if target == PlanTarget::OneShot {
			join.exact = exact.map_or(join.emit == Emit::Off, |(on, _)| on);
			return Ok(join);
		}
		join.exact = exact_or_default(exact, join.emit)?;
		if let Err(mut err) = join.check_forget() {
			if let Some(fragment) = forget_key {
				err.with_fragment(fragment);
			}
			return Err(err);
		}
		if let Some(entry) = column_pick
			&& join.effective_drop_right().is_some()
		{
			return Err(ValueError::from(TypeError::Ast {
				kind: AstErrorKind::UnexpectedToken {
					expected: "a pick by time, or a forget without 'right'".to_string(),
				},
				message: "a column-ordered pick holds one right row per key, and a right forget can free \
					  that row while a row it outranked is still live, leaving the join with nothing to \
					  fall back to"
					.to_string(),
				fragment: entry.key.fragment(),
			}));
		}
		Ok(join)
	}
}

fn compile_join_spans(entry: &AstOperatorWithEntry) -> Result<JoinSpans, ValueError> {
	let Some(AstOperatorWithValue::Block(sides)) = &entry.value else {
		return Err(unknown_key(entry, "a block such as { left: 1h, right: 2h }"));
	};
	let mut spans = JoinSpans {
		left: None,
		right: None,
	};
	for side in sides {
		let (slot, context) = match side.key.word() {
			Some("left") => (&mut spans.left, "the 'left' side"),
			Some("right") => (&mut spans.right, "the 'right' side"),
			_ => return Err(unknown_key(side, "'left' or 'right'")),
		};
		*slot = Some(compile_duration(literal(side)?, DurationBound::Positive, context)?);
	}
	if spans.left.is_none() && spans.right.is_none() {
		return Err(unknown_key(entry, "at least one of 'left' or 'right'"));
	}
	Ok(spans)
}

fn compile_join_pick(
	entry: &AstOperatorWithEntry,
	direction_default: SortDirection,
	alias: &Fragment,
) -> Result<Option<JoinPick>, ValueError> {
	let columns = match &entry.value {
		Some(AstOperatorWithValue::Block(columns)) => columns,
		_ => {
			return Ok(match bool(entry)? {
				true => Some(time_pick(entry, direction_default)),
				false => None,
			});
		}
	};
	if columns.is_empty() {
		return Ok(Some(time_pick(entry, direction_default)));
	}

	let mut keys = Vec::with_capacity(columns.len());
	for column in columns {
		let name = match &column.key {
			AstOperatorWithKey::Word(token) => token.to_owned(),
			AstOperatorWithKey::Column(column) => {
				let owned = match &column.object {
					MaybeQualifiedColumnObject::Unqualified => true,
					MaybeQualifiedColumnObject::Alias(name) => name.text() == alias.text(),
					MaybeQualifiedColumnObject::Qualified {
						name,
						..
					} => name.text() == alias.text(),
				};
				if !owned {
					return Err(AstError::UnexpectedToken {
						expected: format!(
							"a column of '{}': the pick chooses among right rows only",
							alias.text()
						),
						fragment: column.name.to_owned(),
					}
					.into());
				}
				column.name.to_owned()
			}
		};
		let direction = match &column.value {
			None => direction_default.clone(),
			Some(AstOperatorWithValue::Word(token)) => direction(token)?,
			Some(AstOperatorWithValue::Literal(token)) => direction(token)?,
			Some(AstOperatorWithValue::Block(_)) => {
				return Err(unknown_key(column, "'asc' or 'desc' after the column"));
			}
		};
		keys.push(SortKey {
			column: name,
			direction,
		});
	}

	Ok(Some(JoinPick {
		keys,
	}))
}

fn time_pick(entry: &AstOperatorWithEntry, direction: SortDirection) -> JoinPick {
	JoinPick {
		keys: vec![SortKey {
			column: entry.key.fragment().with_text(TIME_COLUMN_NAME),
			direction,
		}],
	}
}

fn direction(token: &AstToken) -> Result<SortDirection, ValueError> {
	if token.kind == TokenKind::Keyword(Keyword::Asc) {
		Ok(SortDirection::Asc)
	} else if token.kind == TokenKind::Keyword(Keyword::Desc) {
		Ok(SortDirection::Desc)
	} else {
		Err(AstError::UnexpectedToken {
			expected: "'asc' or 'desc'".to_string(),
			fragment: token.fragment.to_owned(),
		}
		.into())
	}
}

#[cfg(test)]
mod tests;
