// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap, HashSet},
	mem,
	sync::Arc,
};

use reifydb_model::{execution::ErrorOrigin, metrics::execution::StatementMetrics};
use reifydb_rql_graphql::compiler::compiler::plan::{JunctionRead, KEYS_PARAM, ParentLink, Read};
use reifydb_transaction_api::transaction::query::QueryTransaction;
use reifydb_value::{error::ValueError, params::Params, value::Value};
use tracing::error;

use super::{Deadline, Failure, FieldFault, ReadLimits, ReadStop, is_expected};

pub(crate) struct Reader<'a> {
	pub(crate) tx: &'a mut QueryTransaction,
	pub(crate) limits: &'a ReadLimits,
	pub(crate) statements: Vec<StatementMetrics>,
	pub(crate) rows: usize,
}

fn judge(error: ValueError, origin: Option<ErrorOrigin>, field: String) -> Failure {
	if is_expected(&error) {
		return Failure::Field(FieldFault::Rql(error));
	}
	if origin == Some(ErrorOrigin::Policy) {
		error!("the read policy of '{field}' failed: {error}");
		return Failure::Field(FieldFault::Policy);
	}
	Failure::Query(ReadStop::Unexpected {
		field,
		error,
	})
}

pub(crate) struct ReadRows {
	pub(crate) table: Table,
	pub(crate) used: Vec<usize>,
	pub(crate) by_parent: HashMap<Value, Vec<usize>>,
}

pub(crate) struct Table {
	columns: HashMap<String, usize>,
	rows: Vec<Vec<Value>>,
}

impl Table {
	#[cfg(not(reifydb_single_threaded))]
	pub(crate) fn new(columns: HashMap<String, usize>, rows: Vec<Vec<Value>>) -> Self {
		Self {
			columns,
			rows,
		}
	}

	pub(crate) fn value(&self, row: usize, column: &str) -> &Value {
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
	pub(crate) fn read_top(&mut self, read: &Read) -> Result<ReadRows, Failure> {
		let table = self.run(read, &read.rql, read.params.clone())?;
		let used = cut(read, (0..table.rows.len()).collect());
		Ok(ReadRows {
			table,
			used,
			by_parent: HashMap::new(),
		})
	}

	pub(crate) fn read_children(
		&mut self,
		read: &Read,
		link: &ParentLink,
		parent: &ReadRows,
	) -> Result<ReadRows, Failure> {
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
			return Err(judge(error, result.origin, read.path.join(".")));
		}
		let mut table = Table {
			columns: HashMap::new(),
			rows: Vec::new(),
		};
		for result_set in &result.result_sets {
			let columns = result_set.layout.columns();
			table.columns = columns
				.iter()
				.enumerate()
				.map(|(index, column)| (column.name.clone(), index))
				.collect();
			table.rows.extend(result_set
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

pub(crate) fn join_key(value: &Value) -> Value {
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
