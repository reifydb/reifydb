// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod check;
mod collect;
pub mod compiler;
pub mod describe;
pub mod document;
pub mod parse;
pub mod schema;
pub mod values;

use std::{collections::HashMap, ptr};

use thiserror::Error;

use crate::{
	check::{check, error::CheckErrors},
	compiler::compiler::{
		CompilerError, compile,
		plan::{OperationPlan, PlanLimits, ReadPlan},
		subscription::compile_subscription,
	},
	document::{Definition, Document, Type, executable::OperationType, position::Pos},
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
	#[error("the subscription at {pos} needs a websocket")]
	NeedsWebsocket {
		pos: Pos,
	},
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryFault {
	pub message: String,
	pub positions: Vec<Pos>,
}

impl RqlGraphqlError {
	pub fn faults(&self) -> Vec<QueryFault> {
		match self {
			RqlGraphqlError::Check(errors) => {
				errors.0.iter()
					.map(|error| QueryFault {
						message: error.to_string(),
						positions: match error.positions.is_empty() {
							true => vec![error.at],
							false => error.positions.clone(),
						},
					})
					.collect()
			}
			RqlGraphqlError::Request(error) => vec![QueryFault {
				message: error.to_string(),
				positions: error.position().into_iter().collect(),
			}],
			RqlGraphqlError::Compiler(error) => vec![QueryFault {
				message: error.to_string(),
				positions: vec![error.position()],
			}],
			RqlGraphqlError::NeedsWebsocket {
				pos,
			} => vec![QueryFault {
				message: self.to_string(),
				positions: vec![*pos],
			}],
		}
	}
}

pub fn plan_operation(
	schema: &Schema,
	document: &Document,
	operation: Option<&str>,
	variables: &HashMap<String, InputValue>,
	limits: PlanLimits,
) -> Result<OperationPlan, RqlGraphqlError> {
	let checked = check(schema, document)?;
	let query = Runnable::new(&checked, operation, variables)?;
	Ok(match query.operation().ty {
		OperationType::Subscription => OperationPlan::Subscription(compile_subscription(&query, limits)?),
		OperationType::Query | OperationType::Mutation => OperationPlan::Query(compile(&query, limits)?),
	})
}

pub fn plan_query(
	schema: &Schema,
	document: &Document,
	operation: Option<&str>,
	variables: &HashMap<String, InputValue>,
	limits: PlanLimits,
) -> Result<ReadPlan, RqlGraphqlError> {
	let checked = check(schema, document)?;
	let query = Runnable::new(&checked, operation, variables)?;
	if query.operation().ty == OperationType::Subscription {
		return Err(RqlGraphqlError::NeedsWebsocket {
			pos: position_of(document, &query),
		});
	}
	Ok(compile(&query, limits)?)
}

fn position_of(document: &Document, query: &Runnable<'_>) -> Pos {
	document.definitions
		.iter()
		.find_map(|definition| match definition {
			Definition::Operation(operation) if ptr::eq(&operation.node, query.operation()) => {
				Some(operation.pos)
			}
			_ => None,
		})
		.expect("an operation belongs to its document")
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
