// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::metrics::execution::ExecutionMetrics;
use reifydb_rql_graphql::{
	compiler::compiler::plan::{Read, ReadPlan},
	document::position::Pos,
	schema::Schema,
};
use reifydb_rql_plan::fingerprint::request::fingerprint_request;
use reifydb_runtime::context::clock::Instant;
use reifydb_transaction_api::{error::TransactionError, transaction::query::QueryTransaction};
use reifydb_value::{
	error::ValueError,
	value::{Value, duration::Duration},
};
use thiserror::Error;

use self::{
	answer::build_top,
	rows::{ReadRows, Reader},
	size::AnswerSize,
};

pub(crate) mod answer;
pub(crate) mod rows;
pub mod size;

const EXPECTED: [&str; 4] = ["QUERY_006", "SHUTDOWN", "TXN_004", TransactionError::SHUTTING_DOWN];

#[derive(Debug, PartialEq)]
pub struct Node {
	pub fields: Vec<(String, Answer)>,
}

#[derive(Debug, PartialEq)]
pub enum Answer {
	Value(Value),
	Namespace(Node),
	None,
	One(Node),
	Many(Vec<Node>),
	Failed(ReadError),
}

#[derive(Error, Debug, PartialEq)]
pub enum ReadError {
	#[error("reading '{field}' failed: {error}")]
	Rql {
		field: String,
		pos: Pos,
		error: ValueError,
	},
	#[error("the read policy of '{field}' failed")]
	PolicyFailed {
		field: String,
		pos: Pos,
	},
	#[error("'{field}' has more than one row")]
	SeveralRows {
		field: String,
		pos: Pos,
	},
	#[error("'{field}' is infinite, which a number in JSON cannot be")]
	Infinite {
		field: String,
		pos: Pos,
	},
	#[error("'{field}' holds '{value}', which has no name in GraphQL")]
	UnnamedValue {
		field: String,
		pos: Pos,
		value: String,
	},
}

#[derive(Clone)]
pub struct Deadline {
	pub started: Instant,
	pub budget: Duration,
}

impl Deadline {
	pub fn is_over(&self) -> bool {
		self.started.elapsed() >= self.budget.to_std()
	}
}

#[derive(Clone)]
pub struct ReadLimits {
	pub rows_max: usize,
	pub answer_bytes_max: usize,
	pub deadline: Option<Deadline>,
}

#[derive(Debug)]
pub struct Answered {
	pub node: Node,
	pub metrics: ExecutionMetrics,
	pub rows: usize,
}

#[derive(Error, Debug, PartialEq)]
pub enum ReadStop {
	#[error("the query loads more than {max} rows, use 'first' or 'where'")]
	TooManyRows {
		max: usize,
	},
	#[error("the answer is larger than {max} bytes, use 'first' or 'where'")]
	AnswerTooLarge {
		max: usize,
	},
	#[error("the query took too long")]
	TimedOut,
	#[error("graphql read '{field}' failed: {error}")]
	Unexpected {
		field: String,
		error: ValueError,
	},
}

pub fn is_expected(error: &ValueError) -> bool {
	let code = error.0.code.as_str();
	code.starts_with("POLICY_") || EXPECTED.contains(&code)
}

pub fn read(
	tx: &mut QueryTransaction,
	schema: &Schema,
	plan: &ReadPlan,
	limits: &ReadLimits,
) -> Result<Answered, ReadStop> {
	let mut reader = Reader {
		tx,
		limits,
		statements: Vec::new(),
		rows: 0,
	};
	let mut results: Vec<Outcome> = Vec::with_capacity(plan.reads.len());
	run_reads(&mut reader, &plan.reads, &mut results)?;
	let node = build_top(schema, plan, &results, &plan.fields, &mut AnswerSize::new(limits.answer_bytes_max))?;
	Ok(answered(reader, node))
}

pub(crate) fn run_reads(reader: &mut Reader<'_>, reads: &[Read], results: &mut Vec<Outcome>) -> Result<(), ReadStop> {
	for read in &reads[results.len()..] {
		let rows = match &read.link {
			None => reader.read_top(read),
			Some(link) => match &results[link.parent] {
				Outcome::Rows(parent) => reader.read_children(read, link, parent),
				Outcome::Failed(_) | Outcome::Skipped => {
					results.push(Outcome::Skipped);
					continue;
				}
			},
		};
		results.push(match rows {
			Ok(rows) => Outcome::Rows(rows),
			Err(Failure::Field(error)) => Outcome::Failed(error),
			Err(Failure::Query(stop)) => return Err(stop),
		});
	}
	Ok(())
}

pub(crate) fn answered(reader: Reader<'_>, node: Node) -> Answered {
	let fingerprints = reader.statements.iter().map(|statement| statement.fingerprint).collect::<Vec<_>>();
	Answered {
		metrics: ExecutionMetrics {
			fingerprint: fingerprint_request(&fingerprints),
			statements: reader.statements,
			..Default::default()
		},
		rows: reader.rows,
		node,
	}
}

pub(crate) enum Outcome {
	Rows(ReadRows),
	Failed(FieldFault),
	Skipped,
}

pub(crate) enum FieldFault {
	Rql(ValueError),
	Policy,
}

pub(crate) enum Failure {
	Field(FieldFault),
	Query(ReadStop),
}
