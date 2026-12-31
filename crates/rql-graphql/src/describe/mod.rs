// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod error;
mod expression;
mod model;
mod name;
mod read;
mod render;

use crate::{
	describe::{
		error::DescribeError,
		name::ParentNamespace,
		read::{read_project, sort_by_source, types::ColumnTypes},
		render::render_project,
	},
	document::{Document, position::Pos},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Statement {
	pub rql: String,
	pub pos: Pos,
	pub object: String,
}

pub fn describe(
	document: &Document,
	types: Option<&Document>,
	namespace: &str,
) -> Result<Vec<Statement>, DescribeError> {
	let parent = ParentNamespace::parse(namespace).map_err(|fault| {
		DescribeError::in_file(
			fault,
			Pos {
				line: 1,
				column: 1,
			},
		)
	})?;
	let types = ColumnTypes::read(document, types)?;
	let project = sort_by_source(read_project(document, &types, &parent)?)?;
	render_project(&project, &parent)
}
