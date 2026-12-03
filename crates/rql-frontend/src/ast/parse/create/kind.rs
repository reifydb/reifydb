// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::{AstErrorKind, TypeError, ValueError};

use crate::{ast::parse::edit_distance, token::token::Token};

pub(crate) const CREATE_KINDS: &[&str] = &[
	"NAMESPACE",
	"REMOTE",
	"TABLE",
	"VIEW",
	"DEFERRED",
	"TRANSACTIONAL",
	"RINGBUFFER",
	"SERIES",
	"QUEUE",
	"DICTIONARY",
	"ENUM",
	"INDEX",
	"UNIQUE",
	"PRIMARY",
	"COLUMN",
	"PROCEDURE",
	"FUNCTION",
	"TEST",
	"EVENT",
	"HANDLER",
	"MIGRATION",
	"SOURCE",
	"SINK",
	"HTTP",
	"GRPC",
	"WS",
	"RELATIONSHIP",
	"USER",
	"SERVICE",
	"ROLE",
	"AUTHENTICATION",
	"SESSION",
	"FEATURE",
	"SUBSCRIPTION",
];

pub(crate) const CREATE_DEFERRED_KINDS: &[&str] = &["VIEW", "RINGBUFFER", "SERIES", "QUEUE", "WINDOWED"];

pub(crate) const CREATE_TRANSACTIONAL_KINDS: &[&str] = &["VIEW", "RINGBUFFER", "SERIES"];

const SUGGESTION_DISTANCE_LIMIT: usize = 3;

pub(crate) fn unknown_create_kind(token: &Token<'_>, kinds: &[&str]) -> ValueError {
	let found = token.fragment.text();
	let listed = kinds.join(", ");
	let expected = expected_create_kind(found, kinds);
	let message = format!("expected one of {listed}, found `{found}`");
	unexpected_kind(token, expected, message)
}

fn expected_create_kind(found: &str, kinds: &[&str]) -> String {
	let found = found.to_uppercase();
	let mut closest = None;
	let mut closest_distance = SUGGESTION_DISTANCE_LIMIT;
	for kind in kinds {
		let distance = edit_distance::edit_distance(&found, kind);
		let farther = distance >= closest_distance || distance >= kind.len();
		if farther {
			continue;
		}
		closest = Some(*kind);
		closest_distance = distance;
	}
	match closest {
		Some(kind) => kind.to_string(),
		None => "one of the listed kinds".to_string(),
	}
}

fn unexpected_kind(token: &Token<'_>, expected: String, message: String) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected,
		},
		message,
		fragment: token.fragment.to_owned(),
	})
}
