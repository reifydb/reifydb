// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			query::{AstWindow, AstWindowKind},
		},
		parse::Parser,
	},
	diagnostic::AstError,
	print::precedence::Precedence,
	token::{keyword::Keyword, operator::Operator, separator::Separator},
};

impl Parser {
	pub(crate) fn parse_window(&mut self) -> Result<AstWindow, ValueError> {
		let start = self.current()?;
		let token = self.consume_keyword(Keyword::Window)?;

		let kind = if !self.is_eof() {
			match self.tokens.text(&self.current()?).to_lowercase().as_str() {
				"tumbling" => {
					let _ = self.advance()?;
					AstWindowKind::Tumbling
				}
				"sliding" => {
					let _ = self.advance()?;
					AstWindowKind::Sliding
				}
				"rolling" => {
					let _ = self.advance()?;
					AstWindowKind::Rolling
				}
				"session" => {
					let _ = self.advance()?;
					AstWindowKind::Session
				}
				_ => {
					return Err(AstError::UnexpectedToken {
						expected: "window kind (tumbling, sliding, rolling, session)"
							.to_string(),
						fragment: self.current().map(|t| self.tokens.fragment(&t))?,
					}
					.into());
				}
			}
		} else {
			return Err(AstError::UnexpectedToken {
				expected: "window kind (tumbling, sliding, rolling, session)".to_string(),
				fragment: self.current().map(|t| self.tokens.fragment(&t))?,
			}
			.into());
		};

		self.consume_operator(Operator::OpenCurly)?;
		let mut aggregations = Vec::new();

		loop {
			if self.is_eof() {
				return Err(AstError::UnexpectedToken {
					expected: "}".to_string(),
					fragment: self.current().map(|t| self.tokens.fragment(&t))?,
				}
				.into());
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			aggregations.push(self.parse_node(Precedence::None)?);

			if self.current()?.is_separator(Separator::Comma) {
				let _ = self.advance()?;
			} else if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			} else {
				return Err(AstError::UnexpectedToken {
					expected: ", or }".to_string(),
					fragment: self.current().map(|t| self.tokens.fragment(&t))?,
				}
				.into());
			}
		}

		self.consume_operator(Operator::CloseCurly)?;

		let mut with = None;
		let mut group_by = Vec::new();

		loop {
			if self.is_eof() {
				break;
			}

			let current = self.current()?;
			if current.is_keyword(Keyword::With) {
				if with.is_some() {
					return Err(AstError::UnexpectedToken {
						expected: "a single WITH block".to_string(),
						fragment: self.tokens.fragment(&current),
					}
					.into());
				}
				with = self.parse_operator_with()?;
			} else if current.is_keyword(Keyword::By) {
				let _ = self.advance()?;
				let by_exprs = self.parse_by_clause()?;
				group_by.extend(by_exprs);
			} else {
				break;
			}
		}

		Ok(AstWindow {
			token: self.tokens.fragment(&token),
			kind,
			with,
			aggregations,
			group_by,
			rql: self.source_since(&start),
		})
	}

	fn parse_by_clause(&mut self) -> Result<Vec<Ast>, ValueError> {
		self.consume_operator(Operator::OpenCurly)?;

		let mut group_by = Vec::new();

		loop {
			if self.is_eof() {
				return Err(AstError::UnexpectedToken {
					expected: "}".to_string(),
					fragment: self.current().map(|t| self.tokens.fragment(&t))?,
				}
				.into());
			}

			if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			}

			group_by.push(self.parse_node(Precedence::None)?);

			if self.current()?.is_separator(Separator::Comma) {
				let _ = self.advance()?;
			} else if self.current()?.is_operator(Operator::CloseCurly) {
				break;
			} else {
				return Err(AstError::UnexpectedToken {
					expected: ", or }".to_string(),
					fragment: self.current().map(|t| self.tokens.fragment(&t))?,
				}
				.into());
			}
		}

		self.consume_operator(Operator::CloseCurly)?;
		Ok(group_by)
	}
}

#[cfg(test)]
pub mod tests;
