// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap, HashSet},
	mem,
	sync::Arc,
};

use reifydb_rql_graphql::{
	compiler::compiler::plan::{FieldSource, JunctionRead, KEYS_PARAM, ParentLink, PlanField, Read, ReadPlan},
	schema::Schema,
};
use reifydb_transaction::transaction::query::QueryTransaction;
use reifydb_value::{error::ValueError, params::Params, value::Value};
use thiserror::Error;

use crate::introspection::introspect;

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
		error: ValueError,
	},
	#[error("'{field}' has more than one row")]
	SeveralRows {
		field: String,
	},
}

pub fn read(tx: &mut QueryTransaction, schema: &Schema, plan: &ReadPlan) -> Result<Node, ReadError> {
	let mut results: Vec<ReadRows> = Vec::with_capacity(plan.reads.len());
	for read in &plan.reads {
		let rows = match &read.link {
			None => read_top(tx, read)?,
			Some(link) => read_children(tx, read, link, &results[link.parent])?,
		};
		results.push(rows);
	}
	Ok(build_top(schema, plan, &results, &plan.fields))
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

fn read_top(tx: &mut QueryTransaction, read: &Read) -> Result<ReadRows, ReadError> {
	let table = run(tx, read, &read.rql, read.params.clone())?;
	let used = cut(read, (0..table.rows.len()).collect());
	Ok(ReadRows {
		table,
		used,
		by_parent: HashMap::new(),
	})
}

fn read_children(
	tx: &mut QueryTransaction,
	read: &Read,
	link: &ParentLink,
	parent: &ReadRows,
) -> Result<ReadRows, ReadError> {
	let parent_keys = parent.table.keys(parent.used.iter().copied(), &link.parent_column);
	let single_parent = parent_keys.len() == 1;
	let (child_keys, parents_of) = match &link.junction {
		Some(junction) => read_junction(tx, read, junction, parent_keys)?,
		None => {
			let own = parent_keys.iter().map(join_key).map(|key| (key.clone(), vec![key])).collect();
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
	let table = run(tx, read, &rql, params)?;

	let mut by_parent: HashMap<Value, Vec<usize>> = HashMap::new();
	for row in 0..table.rows.len() {
		for parent in parents_of.get(&join_key(table.value(row, &link.child_column))).into_iter().flatten() {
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

type JoinKeys = (Vec<Value>, HashMap<Value, Vec<Value>>);

fn read_junction(
	tx: &mut QueryTransaction,
	read: &Read,
	junction: &JunctionRead,
	parent_keys: Vec<Value>,
) -> Result<JoinKeys, ReadError> {
	if parent_keys.is_empty() {
		return Ok((Vec::new(), HashMap::new()));
	}
	let params = vec![(KEYS_PARAM.to_string(), Value::list_literal(parent_keys))];
	let table = run(tx, read, &junction.rql, params)?;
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

fn run(tx: &mut QueryTransaction, read: &Read, rql: &str, params: Vec<(String, Value)>) -> Result<Table, ReadError> {
	let result = tx.rql(rql, Params::Named(Arc::new(params.into_iter().collect())));
	if let Some(error) = result.error {
		return Err(ReadError::Rql {
			field: read.path.join("."),
			error,
		});
	}
	let mut table = Table {
		columns: HashMap::new(),
		rows: Vec::new(),
	};
	for frame in &result.frames {
		let columns = frame.layout.columns();
		table.columns =
			columns.iter().enumerate().map(|(index, column)| (column.name.clone(), index)).collect();
		table.rows.extend(frame
			.rows
			.iter()
			.map(|row| columns.iter().map(|column| row.value(column.slot)).collect()));
	}
	Ok(table)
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

fn build_top(schema: &Schema, plan: &ReadPlan, results: &[ReadRows], fields: &[PlanField]) -> Node {
	let build = |field: &PlanField| {
		let answer = match &field.source {
			FieldSource::Namespace(fields) => Answer::Namespace(build_top(schema, plan, results, fields)),
			FieldSource::Read(read) => Answer::Many(build_rows(plan, results, *read, &results[*read].used)),
			FieldSource::TypeName(name) => Answer::Value(Value::Utf8(name.clone())),
			FieldSource::Introspection(field) => introspect(schema, field),
			FieldSource::Column(column) => unreachable!("column {column} outside of a read"),
		};
		(field.key.clone(), answer)
	};
	Node {
		fields: fields.iter().map(build).collect(),
	}
}

fn build_rows(plan: &ReadPlan, results: &[ReadRows], read: usize, rows: &[usize]) -> Vec<Node> {
	rows.iter().map(|row| build_row(plan, results, read, *row)).collect()
}

fn build_row(plan: &ReadPlan, results: &[ReadRows], read: usize, row: usize) -> Node {
	let table = &results[read].table;
	let build = |field: &PlanField| {
		let answer = match &field.source {
			FieldSource::Column(column) => Answer::Value(table.value(row, column).clone()),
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

fn build_children(plan: &ReadPlan, results: &[ReadRows], child: usize, parent: &Table, row: usize) -> Answer {
	let read = &plan.reads[child];
	let link = read.link.as_ref().expect("a nested read has a parent");
	let key = join_key(parent.value(row, &link.parent_column));
	let rows = results[child].by_parent.get(&key).map_or(&[][..], Vec::as_slice);
	if link.cardinality.is_list() {
		return Answer::Many(build_rows(plan, results, child, rows));
	}
	match rows {
		[] => Answer::None,
		[row] => Answer::One(build_row(plan, results, child, *row)),
		_ => Answer::Failed(ReadError::SeveralRows {
			field: read.path.join("."),
		}),
	}
}
