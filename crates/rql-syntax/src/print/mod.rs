// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
pub mod expression;
pub mod ident;
pub mod precedence;
pub mod printer;

use std::borrow::Cow;

use reifydb_value::fragment::Fragment;

use crate::{
	print::{error::PrintError, ident::is_reserved_word, precedence::Precedence},
	token::identifier::{is_identifier_char, is_identifier_start},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryOp {
	Add,
	Sub,
	Mul,
	Div,
	Rem,
	GreaterThan,
	GreaterThanEqual,
	LessThan,
	LessThanEqual,
	Equal,
	NotEqual,
	And,
	Or,
	Xor,
}

impl BinaryOp {
	pub fn as_str(self) -> &'static str {
		match self {
			BinaryOp::Add => "+",
			BinaryOp::Sub => "-",
			BinaryOp::Mul => "*",
			BinaryOp::Div => "/",
			BinaryOp::Rem => "%",
			BinaryOp::GreaterThan => ">",
			BinaryOp::GreaterThanEqual => ">=",
			BinaryOp::LessThan => "<",
			BinaryOp::LessThanEqual => "<=",
			BinaryOp::Equal => "==",
			BinaryOp::NotEqual => "!=",
			BinaryOp::And => "and",
			BinaryOp::Or => "or",
			BinaryOp::Xor => "xor",
		}
	}

	pub fn precedence(self) -> Precedence {
		match self {
			BinaryOp::Add | BinaryOp::Sub => Precedence::Term,
			BinaryOp::Mul | BinaryOp::Div | BinaryOp::Rem => Precedence::Factor,
			BinaryOp::GreaterThan
			| BinaryOp::GreaterThanEqual
			| BinaryOp::LessThan
			| BinaryOp::LessThanEqual
			| BinaryOp::Equal
			| BinaryOp::NotEqual => Precedence::Comparison,
			BinaryOp::And => Precedence::LogicAnd,
			BinaryOp::Or | BinaryOp::Xor => Precedence::LogicOr,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrefixOp {
	Minus,
	Plus,
	Not,
}

impl PrefixOp {
	pub fn as_str(self) -> &'static str {
		match self {
			PrefixOp::Minus => "-",
			PrefixOp::Plus => "+",
			PrefixOp::Not => "not",
		}
	}

	pub fn precedence(self) -> Precedence {
		match self {
			PrefixOp::Minus | PrefixOp::Plus => Precedence::Prefix,
			PrefixOp::Not => Precedence::Assignment,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
	Left,
	Right,
}

pub fn needs_parens(parent: Precedence, child: Precedence, side: Side) -> bool {
	match side {
		Side::Left => child < parent,
		Side::Right => child <= parent,
	}
}

pub fn quote_text(text: &str) -> Result<String, PrintError> {
	if !text.contains('\'') {
		Ok(format!("'{text}'"))
	} else if !text.contains('"') {
		Ok(format!("\"{text}\""))
	} else {
		Err(PrintError::Unrepresentable {
			fragment: Fragment::internal(text),
		})
	}
}

pub fn quote_ident(name: &str) -> Result<Cow<'_, str>, PrintError> {
	if name.contains('`') {
		return Err(PrintError::Unrepresentable {
			fragment: Fragment::internal(name),
		});
	}
	let mut chars = name.chars();
	let bare = chars.next().is_some_and(is_identifier_start)
		&& chars.all(is_identifier_char)
		&& !is_reserved_word(name);
	if bare {
		Ok(Cow::Borrowed(name))
	} else {
		Ok(Cow::Owned(format!("`{name}`")))
	}
}
