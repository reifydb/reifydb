// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum TokenKind {
	EOF,
	Name,
	IntLiteral,
	FloatLiteral,
	StringLiteral,
	BooleanLiteral,

	Exclamation,
	Dollar,
	ParenOpen,
	ParenClose,
	Spread,
	Colon,
	Equals,
	At,
	BracketOpen,
	BracketClose,
	BraceOpen,
	Pipe,
	BraceClose,
}
