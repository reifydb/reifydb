// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::{
	ast::{ast::query::AstAggregate, parse::Parser},
	diagnostic::{AstError, OperationKind},
	token::{keyword::Keyword, operator::Operator},
};

impl<'bump> Parser<'bump> {
	pub(crate) fn parse_aggregate(&mut self) -> Result<AstAggregate<'bump>, ValueError> {
		let start = self.current()?.fragment.offset();
		let token = self.consume_keyword(Keyword::Aggregate)?;

		let projections = if !self.current()?.is_keyword(Keyword::By) {
			if !self.current()?.is_operator(Operator::OpenCurly) {
				return Err(AstError::OperatorMissingBraces {
					kind: OperationKind::Aggregate,
					fragment: token.fragment.to_owned(),
				}
				.into());
			}
			let (nodes, _) = self.parse_expressions(true, Some(Keyword::By))?;
			nodes
		} else {
			Vec::new()
		};

		let by = if !self.is_eof() && self.current().is_ok_and(|t| t.is_keyword(Keyword::By)) {
			let by_token = self.consume_keyword(Keyword::By)?;
			if !self.current()?.is_operator(Operator::OpenCurly) {
				return Err(AstError::OperatorMissingBraces {
					kind: OperationKind::AggregateBy,
					fragment: by_token.fragment.to_owned(),
				}
				.into());
			}
			let (nodes, _) = self.parse_expressions(false, None)?;
			nodes
		} else {
			Vec::new()
		};

		let with = self.parse_operator_with()?;

		Ok(AstAggregate {
			token,
			by,
			map: projections,
			with,
			rql: self.source_since(start),
		})
	}
}

#[cfg(test)]
pub mod tests;
