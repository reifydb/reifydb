// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	operator_with::{Emit, JoinWith},
	row::{JoinPick, JoinSpans},
	sort::SortDirection,
};
use reifydb_rql_syntax::{
	ast::ast::{
		query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithKey, AstOperatorWithValue},
		token::AstToken,
	},
	token::{
		keyword::Keyword,
		token::{Literal, TokenKind},
	},
};
use reifydb_value::{fragment::Fragment, value::duration::Duration};

pub(crate) fn join_with_ast(with: &JoinWith) -> Option<AstOperatorWith> {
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
	let duration = |duration: &Duration| literal(Literal::Duration, duration.to_string());
	let boolean = |value: bool| match value {
		true => literal(Literal::True, "true".to_string()),
		false => literal(Literal::False, "false".to_string()),
	};
	let spans = |spans: &JoinSpans| {
		let sides = [("left", spans.left.as_ref()), ("right", spans.right.as_ref())];
		AstOperatorWithValue::Block(
			sides.into_iter()
				.filter_map(|(side, span)| span.map(|span| entry(side, duration(span))))
				.collect(),
		)
	};

	let mut entries = Vec::new();
	if let Some(drop) = &with.drop {
		entries.push(entry("drop", spans(drop)));
	}
	if let Some(forget) = &with.forget {
		entries.push(entry("forget", spans(forget)));
	}
	match &with.emit {
		Emit::On => {}
		Emit::Off => entries.push(entry("emit", boolean(false))),
		Emit::After(after) => entries.push(entry("emit", duration(after))),
	}
	if with.exact != (with.emit == Emit::Off) {
		entries.push(entry("exact", boolean(with.exact)));
	}
	if let Some(pick) = &with.pick {
		let first = pick.keys.first().map(|key| key.direction.clone()).unwrap_or(SortDirection::Desc);
		let keyword = match first {
			SortDirection::Desc => "latest",
			SortDirection::Asc => "earliest",
		};
		if *pick == JoinPick::by_time(first.clone()) {
			entries.push(entry(keyword, boolean(true)));
		} else {
			let columns = pick
				.keys
				.iter()
				.map(|key| AstOperatorWithEntry {
					key: AstOperatorWithKey::Word(Fragment::internal(key.column.text())),
					value: match (&key.direction, &first) {
						(SortDirection::Asc, SortDirection::Asc)
						| (SortDirection::Desc, SortDirection::Desc) => None,
						(SortDirection::Asc, SortDirection::Desc) => {
							Some(AstOperatorWithValue::Word(AstToken {
								kind: TokenKind::Keyword(Keyword::Asc),
								fragment: Fragment::internal("asc"),
							}))
						}
						(SortDirection::Desc, SortDirection::Asc) => {
							Some(AstOperatorWithValue::Word(AstToken {
								kind: TokenKind::Keyword(Keyword::Desc),
								fragment: Fragment::internal("desc"),
							}))
						}
					},
				})
				.collect();
			entries.push(entry(keyword, AstOperatorWithValue::Block(columns)));
		}
	}

	match entries.is_empty() {
		true => None,
		false => Some(AstOperatorWith {
			token: Fragment::internal("with"),
			entries,
		}),
	}
}
