// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Printer;
use crate::{
	ast::ast::{
		AstApply, AstStatement,
		query::{
			AstAggregate, AstAssert, AstDistinct, AstFrom, AstJoin, AstJoinType, AstOperatorWith,
			AstOperatorWithEntry, AstOperatorWithKey, AstOperatorWithValue, AstSort, AstUsingClause,
			JoinConnector,
		},
	},
	print::{Side, error::PrintError, precedence::Precedence},
	token::token::TokenKind,
};

impl Printer<'_> {
	pub(crate) fn from(&mut self, from: &AstFrom) -> Result<(), PrintError> {
		match from {
			AstFrom::Source {
				source,
				index_name,
				..
			} => {
				if index_name.is_some() {
					return Err(PrintError::Unsupported {
						construct: "from index",
					});
				}
				self.out.push_str("from ");
				self.object(source)
			}
			AstFrom::Variable {
				variable,
				..
			} => {
				if variable.token.text() == "$identity" {
					self.out.push_str("from ");
				}
				self.out.push_str(variable.token.text());
				Ok(())
			}
			AstFrom::Environment {
				..
			} => Err(PrintError::Unsupported {
				construct: "from environment",
			}),
			AstFrom::Inline {
				..
			} => Err(PrintError::Unsupported {
				construct: "from inline",
			}),
			AstFrom::Generator(_) => Err(PrintError::Unsupported {
				construct: "from generator",
			}),
		}
	}

	pub(crate) fn aggregate(&mut self, aggregate: &AstAggregate) -> Result<(), PrintError> {
		self.braced_list("aggregate", &aggregate.map)?;
		if !aggregate.by.is_empty() {
			self.out.push_str(" by ");
			self.braces(&aggregate.by)?;
		}
		self.with(aggregate.with.as_ref())
	}

	pub(crate) fn assert(&mut self, assert: &AstAssert) -> Result<(), PrintError> {
		let (Some(node), None, false) = (&assert.node, &assert.body, assert.expect_error) else {
			return Err(PrintError::Unsupported {
				construct: "assert block",
			});
		};
		self.braced_step("assert", node)?;
		if let Some(message) = &assert.message {
			self.out.push(' ');
			self.text(message.text())?;
		}
		Ok(())
	}

	pub(crate) fn apply(&mut self, apply: &AstApply) -> Result<(), PrintError> {
		self.out.push_str("apply ");
		self.name(apply.operator.token.text())?;
		self.out.push(' ');
		self.braces(&apply.params)?;
		self.with(apply.with.as_ref())
	}

	pub(crate) fn distinct(&mut self, distinct: &AstDistinct) -> Result<(), PrintError> {
		self.out.push_str("distinct ");
		if distinct.columns.is_empty() {
			self.out.push_str("{}");
		} else {
			self.out.push_str("{ ");
			for (i, column) in distinct.columns.iter().enumerate() {
				if i > 0 {
					self.out.push_str(", ");
				}
				self.column(column)?;
			}
			self.out.push_str(" }");
		}
		self.with(distinct.with.as_ref())
	}

	pub(crate) fn sort(&mut self, sort: &AstSort) -> Result<(), PrintError> {
		self.out.push_str("sort { ");
		for (i, column) in sort.columns.iter().enumerate() {
			if i > 0 {
				self.out.push_str(", ");
			}
			self.column(column)?;
			if let Some(Some(direction)) = sort.directions.get(i) {
				self.out.push_str(": ");
				self.out.push_str(&direction.text().to_lowercase());
			}
		}
		self.out.push_str(" }");
		Ok(())
	}

	pub(crate) fn join(&mut self, join: &AstJoin) -> Result<(), PrintError> {
		match join {
			AstJoin::InnerJoin {
				subquery,
				using_clause,
				alias,
				with,
				..
			} => {
				self.out.push_str("join ");
				self.join_body(&subquery.statement, alias.text(), Some(using_clause), with.as_ref())
			}
			AstJoin::LeftJoin {
				subquery,
				using_clause,
				alias,
				with,
				..
			} => {
				self.out.push_str("left join ");
				self.join_body(&subquery.statement, alias.text(), Some(using_clause), with.as_ref())
			}
			AstJoin::NaturalJoin {
				subquery,
				join_type,
				alias,
				with,
				..
			} => {
				self.out.push_str(match join_type {
					None => "natural join ",
					Some(AstJoinType::Left) => "natural left join ",
					Some(AstJoinType::Inner) => "natural inner join ",
				});
				self.join_body(&subquery.statement, alias.text(), None, with.as_ref())
			}
		}
	}

	fn join_body(
		&mut self,
		right: &AstStatement,
		alias: &str,
		using: Option<&AstUsingClause>,
		with: Option<&AstOperatorWith>,
	) -> Result<(), PrintError> {
		self.sub_query(right)?;
		self.out.push_str(" as ");
		self.name(alias)?;
		if let Some(using) = using {
			self.out.push_str(" using ");
			for pair in &using.pairs {
				self.out.push('(');
				self.node(&pair.first, Precedence::None, Side::Left)?;
				self.out.push_str(", ");
				self.node(&pair.second, Precedence::None, Side::Left)?;
				self.out.push(')');
				match pair.connector {
					Some(JoinConnector::And) => self.out.push_str(" and "),
					Some(JoinConnector::Or) => self.out.push_str(" or "),
					None => {}
				}
			}
		}
		self.with(with)
	}

	fn with(&mut self, with: Option<&AstOperatorWith>) -> Result<(), PrintError> {
		if let Some(with) = with {
			self.out.push_str(" with ");
			self.with_entries(&with.entries)?;
		}
		Ok(())
	}

	fn with_entries(&mut self, entries: &[AstOperatorWithEntry]) -> Result<(), PrintError> {
		self.out.push_str("{ ");
		for (i, entry) in entries.iter().enumerate() {
			if i > 0 {
				self.out.push_str(", ");
			}
			match &entry.key {
				AstOperatorWithKey::Word(word) => self.name(word.text())?,
				AstOperatorWithKey::Column(column) => self.column(column)?,
			}
			if let Some(value) = &entry.value {
				self.out.push_str(": ");
				match value {
					AstOperatorWithValue::Literal(token) => self.token(token)?,
					AstOperatorWithValue::Word(token) => match token.kind {
						TokenKind::Keyword(_) => self.out.push_str(token.fragment.text()),
						_ => self.name(token.fragment.text())?,
					},
					AstOperatorWithValue::Block(entries) => self.with_entries(entries)?,
				}
			}
		}
		self.out.push_str(" }");
		Ok(())
	}
}
