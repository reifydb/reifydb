// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_expression::AliasExpression;

#[derive(Debug, Clone, PartialEq)]
pub enum InlineRows {
	Rows(Vec<Vec<AliasExpression>>),
	Template {
		row: Vec<AliasExpression>,
		run: u32,
	},
}

impl InlineRows {
	pub fn rows(&self) -> &[Vec<AliasExpression>] {
		match self {
			InlineRows::Rows(rows) => rows,
			InlineRows::Template {
				run,
				..
			} => panic!("row run {run} reached a reader before the copy step expanded it"),
		}
	}

	pub fn rows_mut(&mut self) -> &mut Vec<Vec<AliasExpression>> {
		match self {
			InlineRows::Rows(rows) => rows,
			InlineRows::Template {
				run,
				..
			} => panic!("row run {run} reached a reader before the copy step expanded it"),
		}
	}

	pub fn into_rows(self) -> Vec<Vec<AliasExpression>> {
		match self {
			InlineRows::Rows(rows) => rows,
			InlineRows::Template {
				run,
				..
			} => panic!("row run {run} reached a reader before the copy step expanded it"),
		}
	}
}
