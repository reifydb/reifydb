// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowSize},
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_rql_syntax::{
	ast::ast::{
		query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithKey, AstOperatorWithValue},
		token::AstToken,
	},
	print::error::PrintError,
	token::token::{Literal, TokenKind},
};
use reifydb_value::fragment::Fragment;

pub(crate) fn apply_with_ast(with: &ApplyWith) -> Result<Option<AstOperatorWith>, PrintError> {
	let entry = |key: &str, value: AstOperatorWithValue| AstOperatorWithEntry {
		key: AstOperatorWithKey::Word(Fragment::internal(key)),
		value: Some(value),
	};
	let literal = |kind: Literal, text: String| {
		AstOperatorWithValue::Literal(AstToken {
			kind: TokenKind::Literal(kind),
			fragment: Fragment::internal(text),
		})
	};
	let word = |text: &str| {
		AstOperatorWithValue::Word(AstToken {
			kind: TokenKind::Identifier,
			fragment: Fragment::internal(text),
		})
	};
	let size = |size: &WindowSize| match size {
		WindowSize::Duration(duration) => literal(Literal::Duration, duration.to_string()),
		WindowSize::Slots(count) => literal(Literal::Number, count.to_string()),
	};
	let span = |span: &WithSpan| match span {
		WithSpan::Duration(duration) => literal(Literal::Duration, duration.to_string()),
		WithSpan::Slots(count) => literal(Literal::Number, count.to_string()),
	};
	let size_entry = |value: &WindowSize| match value {
		WindowSize::Duration(_) => entry("duration", size(value)),
		WindowSize::Slots(_) => entry("slots", size(value)),
	};

	let mut entries = Vec::new();
	let immutable = match &with.windows {
		Windows::NoWindow {
			immutable,
		} => immutable,
		Windows::Single(kind, immutable) => {
			match kind {
				WindowKind::Tumbling {
					size: window,
				} => {
					entries.push(entry("window", word("tumbling")));
					entries.push(size_entry(window));
				}
				WindowKind::Sliding {
					size: window,
					slide,
				} => {
					entries.push(entry("window", word("sliding")));
					entries.push(size_entry(window));
					entries.push(entry("slide", size(slide)));
				}
				WindowKind::Rolling {
					size: window,
					lag,
					pane,
					on_empty,
				} => {
					entries.push(entry("window", word("rolling")));
					entries.push(size_entry(window));
					if let Some(pane) = pane {
						entries.push(entry(
							"pane",
							literal(Literal::Duration, pane.to_string()),
						));
					}
					if let Some(lag) = lag {
						entries.push(entry("lag", literal(Literal::Duration, lag.to_string())));
					}
					match on_empty {
						OnEmpty::Remove => {}
						OnEmpty::Carry => entries.push(entry(
							"on",
							AstOperatorWithValue::Block(vec![entry(
								"empty",
								word("carry"),
							)]),
						)),
						OnEmpty::Zero => {
							return Err(PrintError::Unsupported {
								construct: "apply on empty zero",
							});
						}
					}
				}
				WindowKind::Session {
					gap,
				} => {
					entries.push(entry("window", word("session")));
					entries.push(entry("gap", literal(Literal::Duration, gap.to_string())));
				}
			}
			immutable
		}
		Windows::Members(_) => {
			return Err(PrintError::Unsupported {
				construct: "apply window members",
			});
		}
	};
	if let Some(drop) = &with.drop {
		entries.push(entry("drop", span(drop)));
	}
	if let Some(forget) = &with.forget {
		entries.push(entry("forget", literal(Literal::Duration, forget.to_string())));
	}
	if let Some(immutable) = immutable {
		entries.push(entry("immutable", span(immutable)));
	}

	Ok(match entries.is_empty() {
		true => None,
		false => Some(AstOperatorWith {
			token: Fragment::internal("with"),
			entries,
		}),
	})
}
