// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_rql_graphql::{
	compiler::compiler::plan::{FieldSource, PlanField, Read, ReadPlan},
	schema::Schema,
};
use reifydb_value::{error::ValueError, value::Value};

use super::{
	Answer, FieldFault, Node, Outcome, ReadError, ReadStop,
	rows::{ReadRows, Table, join_key},
	size::AnswerSize,
};
use crate::introspection::introspect;

pub(crate) fn build_top(
	schema: &Schema,
	plan: &ReadPlan,
	results: &[Outcome],
	fields: &[PlanField],
	size: &mut AnswerSize,
) -> Result<Node, ReadStop> {
	let mut build = |field: &PlanField| {
		let answer = match &field.source {
			FieldSource::Namespace(fields) => {
				Answer::Namespace(build_top(schema, plan, results, fields, size)?)
			}
			FieldSource::Read(read) => match rows_of(results, *read) {
				Ok(rows) => Answer::Many(build_rows(&plan.reads, results, *read, &rows.used, size)?),
				Err(error) => failed(&plan.reads[*read], error),
			},
			FieldSource::TypeName(name) => Answer::Value(Value::Utf8(name.clone())),
			FieldSource::Introspection(field) => introspect(schema, field, size)?,
			FieldSource::Column {
				name,
				..
			} => unreachable!("column {name} outside of a read"),
		};
		size.field(&field.key, answer)
	};
	let mut built = Vec::with_capacity(fields.len());
	for field in fields {
		built.push(build(field)?);
	}
	Ok(Node {
		fields: built,
	})
}

fn build_rows(
	reads: &[Read],
	results: &[Outcome],
	read: usize,
	rows: &[usize],
	size: &mut AnswerSize,
) -> Result<Vec<Node>, ReadStop> {
	let mut built = Vec::with_capacity(rows.len());
	for row in rows {
		built.push(build_row(reads, results, read, *row, &reads[read].fields, size)?);
	}
	Ok(built)
}

pub(crate) fn build_row(
	reads: &[Read],
	results: &[Outcome],
	read: usize,
	row: usize,
	fields: &[PlanField],
	size: &mut AnswerSize,
) -> Result<Node, ReadStop> {
	let table = match rows_of(results, read) {
		Ok(rows) => &rows.table,
		Err(_) => unreachable!("a failed read has no row"),
	};
	let mut build = |field: &PlanField| {
		let answer = match &field.source {
			FieldSource::Column {
				name,
				enum_names,
			} => {
				let field_path = || format!("{}.{}", reads[read].path.join("."), field.key);
				match (table.value(row, name), enum_names) {
					(value, Some(names)) => match enum_value(value, names) {
						Ok(value) => Answer::Value(value),
						Err(stored) => Answer::Failed(ReadError::UnnamedValue {
							field: field_path(),
							pos: field.pos,
							value: stored,
						}),
					},
					(value, None) if is_infinite(value) => Answer::Failed(ReadError::Infinite {
						field: field_path(),
						pos: field.pos,
					}),
					(value, None) => Answer::Value(value.clone()),
				}
			}
			FieldSource::Read(child) => build_children(reads, results, *child, table, row, size)?,
			FieldSource::TypeName(name) => Answer::Value(Value::Utf8(name.clone())),
			FieldSource::Namespace(_) | FieldSource::Introspection(_) => {
				unreachable!("'{}' inside of a read", field.key)
			}
		};
		size.field(&field.key, answer)
	};
	let mut built = Vec::with_capacity(fields.len());
	for field in fields {
		built.push(build(field)?);
	}
	Ok(Node {
		fields: built,
	})
}

fn build_children(
	reads: &[Read],
	results: &[Outcome],
	child: usize,
	parent: &Table,
	row: usize,
	size: &mut AnswerSize,
) -> Result<Answer, ReadStop> {
	let read = &reads[child];
	let link = read.link.as_ref().expect("a nested read has a parent");
	let key = join_key(parent.value(row, &link.parent_column));
	let own = match rows_of(results, child) {
		Ok(rows) => rows,
		Err(error) => return Ok(failed(read, error)),
	};
	let rows = own.by_parent.get(&key).map_or(&[][..], Vec::as_slice);
	if link.cardinality.is_list() {
		return Ok(Answer::Many(build_rows(reads, results, child, rows, size)?));
	}
	Ok(match rows {
		[] => Answer::None,
		[row] => Answer::One(build_row(reads, results, child, *row, &read.fields, size)?),
		_ => Answer::Failed(ReadError::SeveralRows {
			field: read.path.join("."),
			pos: read.pos,
		}),
	})
}

fn rows_of(results: &[Outcome], read: usize) -> Result<&ReadRows, &FieldFault> {
	match &results[read] {
		Outcome::Rows(rows) => Ok(rows),
		Outcome::Failed(error) => Err(error),
		Outcome::Skipped => unreachable!("a read below a failed one is never shown"),
	}
}

fn failed(read: &Read, fault: &FieldFault) -> Answer {
	match fault {
		FieldFault::Rql(error) => Answer::Failed(ReadError::Rql {
			field: read.path.join("."),
			pos: read.pos,
			error: ValueError(error.0.clone()),
		}),
		FieldFault::Policy => Answer::Failed(ReadError::PolicyFailed {
			field: read.path.join("."),
			pos: read.pos,
		}),
	}
}

fn is_infinite(value: &Value) -> bool {
	match value {
		Value::Float32(float) => float.is_infinite(),
		Value::Float64(float) => float.is_infinite(),
		_ => false,
	}
}

fn enum_value(value: &Value, names: &HashMap<String, String>) -> Result<Value, String> {
	let stored = match value {
		Value::Enum(variant) => variant.variant.as_str(),
		Value::Utf8(text) => text.as_str(),
		value if value.is_none() => return Ok(value.clone()),
		other => return Err(other.to_string()),
	};
	names.get(stored).map(|name| Value::Utf8(name.clone())).ok_or_else(|| stored.to_string())
}
