// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap, HashSet},
	mem,
	sync::Arc,
};

use reifydb_model::metrics::execution::{ExecutionMetrics, StatementMetrics};
use reifydb_rql_compiler::fingerprint::request::fingerprint_request;
use reifydb_rql_graphql::{
	compiler::compiler::plan::{FieldSource, JunctionRead, KEYS_PARAM, ParentLink, PlanField, Read, ReadPlan},
	document::position::Pos,
	schema::Schema,
};
use reifydb_runtime::context::clock::Instant;
use reifydb_transaction::{error::TransactionError, transaction::query::QueryTransaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, duration::Duration},
};
use thiserror::Error;

use crate::introspection::introspect;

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
	#[error("'{field}' has more than one row")]
	SeveralRows {
		field: String,
		pos: Pos,
	},
	#[error("'{field}' is infinite, which a Float cannot be")]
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
	for read in &plan.reads {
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
	let fingerprints = reader.statements.iter().map(|statement| statement.fingerprint).collect::<Vec<_>>();
	Ok(Answered {
		metrics: ExecutionMetrics {
			fingerprint: fingerprint_request(&fingerprints),
			statements: reader.statements,
			..Default::default()
		},
		rows: reader.rows,
		node: build_top(schema, plan, &results, &plan.fields),
	})
}

struct Reader<'a> {
	tx: &'a mut QueryTransaction,
	limits: &'a ReadLimits,
	statements: Vec<StatementMetrics>,
	rows: usize,
}

enum Outcome {
	Rows(ReadRows),
	Failed(ValueError),
	Skipped,
}

enum Failure {
	Field(ValueError),
	Query(ReadStop),
}

struct ReadRows {
	table: Table,
	used: Vec<usize>,
	by_parent: HashMap<Value, Vec<usize>>,
}

struct Table {
	columns: HashMap<String, usize>,
	rows: Vec<Vec<Value>>,
}

impl Table {
	fn value(&self, row: usize, column: &str) -> &Value {
		&self.rows[row][self.columns[column]]
	}

	fn keys(&self, rows: impl IntoIterator<Item = usize>, column: &str) -> Vec<Value> {
		let mut seen = HashSet::new();
		rows.into_iter()
			.map(|row| self.value(row, column))
			.filter(|value| !value.is_none() && seen.insert(join_key(value)))
			.cloned()
			.collect()
	}
}

type JoinKeys = (Vec<Value>, HashMap<Value, Vec<Value>>);

impl Reader<'_> {
	fn read_top(&mut self, read: &Read) -> Result<ReadRows, Failure> {
		let table = self.run(read, &read.rql, read.params.clone())?;
		let used = cut(read, (0..table.rows.len()).collect());
		Ok(ReadRows {
			table,
			used,
			by_parent: HashMap::new(),
		})
	}

	fn read_children(&mut self, read: &Read, link: &ParentLink, parent: &ReadRows) -> Result<ReadRows, Failure> {
		let parent_keys = parent.table.keys(parent.used.iter().copied(), &link.parent_column);
		let single_parent = parent_keys.len() == 1;
		let (child_keys, parents_of) = match &link.junction {
			Some(junction) => self.read_junction(read, junction, parent_keys)?,
			None => {
				let own =
					parent_keys.iter().map(join_key).map(|key| (key.clone(), vec![key])).collect();
				(parent_keys, own)
			}
		};
		if child_keys.is_empty() {
			return Ok(ReadRows {
				table: Table {
					columns: HashMap::new(),
					rows: Vec::new(),
				},
				used: Vec::new(),
				by_parent: HashMap::new(),
			});
		}

		let mut rql = read.rql.clone();
		if let (true, Some(first)) = (single_parent, read.first) {
			rql.push_str(&format!(" | take {}", read.skip + first));
		}
		let mut params = read.params.clone();
		params.push((KEYS_PARAM.to_string(), Value::list_literal(child_keys)));
		let table = self.run(read, &rql, params)?;

		let mut by_parent: HashMap<Value, Vec<usize>> = HashMap::new();
		for row in 0..table.rows.len() {
			for parent in
				parents_of.get(&join_key(table.value(row, &link.child_column))).into_iter().flatten()
			{
				by_parent.entry(parent.clone()).or_default().push(row);
			}
		}
		for rows in by_parent.values_mut() {
			*rows = cut(read, mem::take(rows));
		}
		let used = by_parent.values().flatten().copied().collect::<BTreeSet<_>>().into_iter().collect();
		Ok(ReadRows {
			table,
			used,
			by_parent,
		})
	}

	fn read_junction(
		&mut self,
		read: &Read,
		junction: &JunctionRead,
		parent_keys: Vec<Value>,
	) -> Result<JoinKeys, Failure> {
		if parent_keys.is_empty() {
			return Ok((Vec::new(), HashMap::new()));
		}
		let params = vec![(KEYS_PARAM.to_string(), Value::list_literal(parent_keys))];
		let table = self.run(read, &junction.rql, params)?;
		let mut parents_of: HashMap<Value, Vec<Value>> = HashMap::new();
		for row in 0..table.rows.len() {
			let child = table.value(row, &junction.child_column);
			if !child.is_none() {
				let parent = join_key(table.value(row, &junction.parent_column));
				parents_of.entry(join_key(child)).or_default().push(parent);
			}
		}
		Ok((table.keys(0..table.rows.len(), &junction.child_column), parents_of))
	}

	fn run(&mut self, read: &Read, rql: &str, params: Vec<(String, Value)>) -> Result<Table, Failure> {
		if self.limits.deadline.as_ref().is_some_and(Deadline::is_over) {
			return Err(Failure::Query(ReadStop::TimedOut));
		}
		let rows_left = self.limits.rows_max - self.rows;
		let rql = match i64::try_from(rows_left).ok().and_then(|rows| rows.checked_add(1)) {
			Some(one_more) => format!("{rql} | take {one_more}"),
			None => rql.to_string(),
		};
		let result = self.tx.rql(&rql, Params::Named(Arc::new(params.into_iter().collect())));
		self.statements.extend(result.metrics.statements);
		if let Some(error) = result.error {
			return Err(match is_expected(&error) {
				true => Failure::Field(error),
				false => Failure::Query(ReadStop::Unexpected {
					field: read.path.join("."),
					error,
				}),
			});
		}
		let mut table = Table {
			columns: HashMap::new(),
			rows: Vec::new(),
		};
		for frame in &result.frames {
			let columns = frame.layout.columns();
			table.columns = columns
				.iter()
				.enumerate()
				.map(|(index, column)| (column.name.clone(), index))
				.collect();
			table.rows.extend(frame
				.rows
				.iter()
				.map(|row| columns.iter().map(|column| row.value(column.slot)).collect()));
		}
		if table.rows.len() > rows_left {
			return Err(Failure::Query(ReadStop::TooManyRows {
				max: self.limits.rows_max,
			}));
		}
		self.rows += table.rows.len();
		Ok(table)
	}
}

fn cut(read: &Read, rows: Vec<usize>) -> Vec<usize> {
	let skip = usize::try_from(read.skip).unwrap_or(usize::MAX);
	let first = read.first.map_or(usize::MAX, |first| usize::try_from(first).unwrap_or(usize::MAX));
	rows.into_iter().skip(skip).take(first).collect()
}

fn join_key(value: &Value) -> Value {
	match value {
		Value::Int8(v) => Value::Int128((*v).into()),
		Value::Int16(v) => Value::Int128((*v).into()),
		Value::Int32(v) => Value::Int128((*v).into()),
		Value::Int64(v) => Value::Int128((*v).into()),
		Value::Uint8(v) => Value::Int128((*v).into()),
		Value::Uint16(v) => Value::Int128((*v).into()),
		Value::Uint32(v) => Value::Int128((*v).into()),
		Value::Uint64(v) => Value::Int128((*v).into()),
		Value::Uint128(v) => i128::try_from(*v).map_or_else(|_| value.clone(), Value::Int128),
		other => other.clone(),
	}
}

fn build_top(schema: &Schema, plan: &ReadPlan, results: &[Outcome], fields: &[PlanField]) -> Node {
	let build = |field: &PlanField| {
		let answer = match &field.source {
			FieldSource::Namespace(fields) => Answer::Namespace(build_top(schema, plan, results, fields)),
			FieldSource::Read(read) => match rows_of(results, *read) {
				Ok(rows) => Answer::Many(build_rows(plan, results, *read, &rows.used)),
				Err(error) => failed(&plan.reads[*read], error),
			},
			FieldSource::TypeName(name) => Answer::Value(Value::Utf8(name.clone())),
			FieldSource::Introspection(field) => introspect(schema, field),
			FieldSource::Column {
				name,
				..
			} => unreachable!("column {name} outside of a read"),
		};
		(field.key.clone(), answer)
	};
	Node {
		fields: fields.iter().map(build).collect(),
	}
}

fn build_rows(plan: &ReadPlan, results: &[Outcome], read: usize, rows: &[usize]) -> Vec<Node> {
	rows.iter().map(|row| build_row(plan, results, read, *row)).collect()
}

fn build_row(plan: &ReadPlan, results: &[Outcome], read: usize, row: usize) -> Node {
	let table = match rows_of(results, read) {
		Ok(rows) => &rows.table,
		Err(error) => unreachable!("a failed read has no row: {error}"),
	};
	let build = |field: &PlanField| {
		let answer = match &field.source {
			FieldSource::Column {
				name,
				enum_names,
			} => {
				let field_path = || format!("{}.{}", plan.reads[read].path.join("."), field.key);
				match (table.value(row, name), enum_names) {
					(value, Some(names)) => match enum_value(value, names) {
						Ok(value) => Answer::Value(value),
						Err(stored) => Answer::Failed(ReadError::UnnamedValue {
							field: field_path(),
							pos: field.pos,
							value: stored.to_string(),
						}),
					},
					(value, None) if is_infinite(value) => Answer::Failed(ReadError::Infinite {
						field: field_path(),
						pos: field.pos,
					}),
					(value, None) => Answer::Value(value.clone()),
				}
			}
			FieldSource::Read(child) => build_children(plan, results, *child, table, row),
			FieldSource::TypeName(name) => Answer::Value(Value::Utf8(name.clone())),
			FieldSource::Namespace(_) | FieldSource::Introspection(_) => {
				unreachable!("'{}' inside of a read", field.key)
			}
		};
		(field.key.clone(), answer)
	};
	Node {
		fields: plan.reads[read].fields.iter().map(build).collect(),
	}
}

fn build_children(plan: &ReadPlan, results: &[Outcome], child: usize, parent: &Table, row: usize) -> Answer {
	let read = &plan.reads[child];
	let link = read.link.as_ref().expect("a nested read has a parent");
	let key = join_key(parent.value(row, &link.parent_column));
	let own = match rows_of(results, child) {
		Ok(rows) => rows,
		Err(error) => return failed(read, error),
	};
	let rows = own.by_parent.get(&key).map_or(&[][..], Vec::as_slice);
	if link.cardinality.is_list() {
		return Answer::Many(build_rows(plan, results, child, rows));
	}
	match rows {
		[] => Answer::None,
		[row] => Answer::One(build_row(plan, results, child, *row)),
		_ => Answer::Failed(ReadError::SeveralRows {
			field: read.path.join("."),
			pos: read.pos,
		}),
	}
}

fn rows_of(results: &[Outcome], read: usize) -> Result<&ReadRows, &ValueError> {
	match &results[read] {
		Outcome::Rows(rows) => Ok(rows),
		Outcome::Failed(error) => Err(error),
		Outcome::Skipped => unreachable!("a read below a failed one is never shown"),
	}
}

fn failed(read: &Read, error: &ValueError) -> Answer {
	Answer::Failed(ReadError::Rql {
		field: read.path.join("."),
		pos: read.pos,
		error: ValueError(error.0.clone()),
	})
}

fn is_infinite(value: &Value) -> bool {
	match value {
		Value::Float32(float) => float.is_infinite(),
		Value::Float64(float) => float.is_infinite(),
		_ => false,
	}
}

fn enum_value<'a>(value: &'a Value, names: &HashMap<String, String>) -> Result<Value, &'a str> {
	let stored = match value {
		Value::Enum(variant, _) => variant.variant.as_str(),
		Value::Utf8(text) => text.as_str(),
		value if value.is_none() => return Ok(value.clone()),
		other => unreachable!("an enum column holds {other}"),
	};
	names.get(stored).map(|name| Value::Utf8(name.clone())).ok_or(stored)
}
