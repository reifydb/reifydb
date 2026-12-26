// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod check;
mod collect;
pub mod compiler;
pub mod document;
pub mod parse;
pub mod schema;
pub mod values;

use std::collections::HashMap;

use thiserror::Error;

use crate::{
	check::{check, error::CheckErrors},
	compiler::compiler::{CompilerError, compile, plan::ReadPlan},
	document::{Document, Type},
	schema::Schema,
	values::{InputValue, RequestError, Runnable},
};

#[derive(Error, Debug)]
pub enum RqlGraphqlError {
	#[error(transparent)]
	Check(#[from] CheckErrors),
	#[error(transparent)]
	Request(#[from] RequestError),
	#[error(transparent)]
	Compiler(#[from] CompilerError),
}

pub fn plan_query(
	schema: &Schema,
	document: &Document,
	operation: Option<&str>,
	variables: &HashMap<String, InputValue>,
) -> Result<ReadPlan, RqlGraphqlError> {
	let checked = check(schema, document)?;
	let query = Runnable::new(&checked, operation, variables)?;
	Ok(compile(&query)?)
}

#[derive(Debug, Clone, Copy)]
struct TypeAt<'a> {
	ty: &'a Type,
	depth: usize,
}

impl<'a> TypeAt<'a> {
	fn new(ty: &'a Type) -> Self {
		Self {
			ty,
			depth: 0,
		}
	}

	fn is_list(self) -> bool {
		self.depth < self.ty.lists_nullable.len()
	}

	fn is_nullable(self) -> bool {
		self.ty.lists_nullable.get(self.depth).copied().unwrap_or(self.ty.nullable)
	}

	fn item(self) -> Self {
		Self {
			ty: self.ty,
			depth: self.depth + usize::from(self.is_list()),
		}
	}

	fn name(self) -> &'a str {
		&self.ty.name.0
	}

	fn text(self) -> String {
		let mark = |nullable: bool| match nullable {
			true => "",
			false => "!",
		};
		let mut text = format!("{}{}", self.name(), mark(self.ty.nullable));
		for nullable in self.ty.lists_nullable[self.depth..].iter().rev() {
			text = format!("[{text}]{}", mark(*nullable));
		}
		text
	}
}
