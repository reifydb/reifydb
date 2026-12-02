// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::TypeId, collections::HashMap, fmt::Write, ops::Bound, sync::LazyLock};

use reifydb_core::{interface::catalog::flow::OperatorId, key::operator::traits::Keyspace};
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_sqlite::batch::values_placeholders;

use crate::persistent::sqlite::typed::{SqlKey, clause::bound_clause, column::primary_key};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Statement {
	Set(usize),
	Remove(usize),
	GetBatch(usize),
	Sizes(usize),
	Bounded(Bound<()>, Bound<()>, &'static str),
	KeysAfter(Bound<()>),
	Census,
	Clear,
	Occupied,
}

struct Template {
	head: String,
	tail: String,
}

impl Template {
	fn of<K: Keyspace>(statement: Statement) -> Self {
		let (lead, tail) = match statement {
			Statement::Set(rows) => (
				"INSERT INTO \"".to_string(),
				format!(
					"\" ({}\"bytes\") VALUES {}\n\
					 ON CONFLICT ({}) DO UPDATE SET \"bytes\" = excluded.\"bytes\"",
					K::key_columns(),
					values_placeholders(rows, K::columns().len() + 1),
					primary_key(K::columns())
				),
			),
			Statement::Remove(rows) => ("DELETE FROM \"".to_string(), format!("\"{}", K::key_in(rows))),
			Statement::GetBatch(rows) => (
				format!("SELECT {}\"bytes\" FROM \"", K::key_columns()),
				format!("\"{}", K::key_in(rows)),
			),
			Statement::Sizes(rows) => (
				format!(
					"SELECT {}CASE typeof(\"bytes\") WHEN 'blob' THEN length(\"bytes\") END FROM \"",
					K::key_columns()
				),
				format!("\"{}", K::key_in(rows)),
			),
			Statement::Bounded(start, end, order) => {
				let mut at = 1;
				let start_clause = bound_clause::<K>(start, ">=", ">", at);
				if !matches!(start, Bound::Unbounded) {
					at += K::columns().len();
				}
				let end_clause = bound_clause::<K>(end, "<=", "<", at);
				(
					format!("SELECT {}\"bytes\" FROM \"", K::key_columns()),
					format!(
						"\" WHERE 1{}{}{} LIMIT ",
						start_clause,
						end_clause,
						K::ordering(order)
					),
				)
			}
			Statement::KeysAfter(after) => {
				let columns = match K::columns().is_empty() {
					true => "1".to_string(),
					false => K::column_list(),
				};
				(
					format!("SELECT {} FROM \"", columns),
					format!(
						"\" WHERE 1{}{} LIMIT ",
						bound_clause::<K>(after, ">=", ">", 1),
						K::ordering("ASC")
					),
				)
			}
			Statement::Census => (
				"SELECT COUNT(*), COALESCE(SUM(LENGTH(\"bytes\")), 0), COUNT(CASE typeof(\"bytes\") WHEN 'blob' THEN NULL ELSE 1 END) FROM \"".to_string(),
				"\"".to_string(),
			),
			Statement::Clear => ("DELETE FROM \"".to_string(), "\"".to_string()),
			Statement::Occupied => ("SELECT EXISTS (SELECT 1 FROM \"".to_string(), "\")".to_string()),
		};
		Self {
			head: format!("{lead}operator_{}_", K::NAME.to_ascii_lowercase()),
			tail,
		}
	}

	fn render(&self, operator: OperatorId, limit: Option<u64>) -> String {
		let mut sql = String::with_capacity(self.head.len() + self.tail.len() + 40);
		sql.push_str(&self.head);
		write!(sql, "{}", operator.0).expect("a String accepts every write");
		sql.push_str(&self.tail);
		if let Some(limit) = limit {
			write!(sql, "{}", limit as i64).expect("a String accepts every write");
		}
		sql
	}
}

static TEMPLATES: LazyLock<RwLock<HashMap<(TypeId, Statement), Template>>> =
	LazyLock::new(|| RwLock::new(HashMap::new()));

pub(crate) fn sql<K: Keyspace>(statement: Statement, operator: OperatorId, limit: Option<u64>) -> String {
	let key = (TypeId::of::<K>(), statement);
	if let Some(template) = TEMPLATES.read().get(&key) {
		return template.render(operator, limit);
	}
	let template = Template::of::<K>(statement);
	let rendered = template.render(operator, limit);
	TEMPLATES.write().entry(key).or_insert(template);
	rendered
}
