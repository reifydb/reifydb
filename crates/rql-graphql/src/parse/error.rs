// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
//
// This file includes and modifies code from the async-graphql project (https://github.com/async-graphql/async-graphql),
// async-graphql-parser 7.2.1, src/lib.rs,
// originally licensed under the MIT License or the Apache License, Version 2.0.
// Original authors:
//   sunli, Koxiaet
//
// The original Apache License can be found at:
//   http://www.apache.org/licenses/LICENSE-2.0

use std::fmt::Display;

use thiserror::Error;

use crate::document::position::Pos;

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
	#[error("{message}")]
	Syntax {
		message: String,
		start: Pos,
		end: Option<Pos>,
	},
	#[error("Nesting deeper than {max} levels at line {}, column {}", pos.line, pos.column)]
	TooDeep {
		max: usize,
		pos: Pos,
	},
}

impl ParseError {
	pub fn position(&self) -> Pos {
		match self {
			ParseError::Syntax {
				start,
				..
			} => *start,
			ParseError::TooDeep {
				pos,
				..
			} => *pos,
		}
	}

	pub(crate) fn at(message: impl Display, pos: Pos) -> Self {
		ParseError::Syntax {
			message: format!("{message} at {pos}"),
			start: pos,
			end: None,
		}
	}
}
