// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::TypeId, collections::HashMap, fmt::Write, ops::Bound, slice::from_ref, sync::LazyLock};

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{keyspace::KeyspaceSpec, state::GroupId, traits::Keyspace},
		typed::{
			direction::Direction,
			layout::{KeyColumn, KeyColumnType, KeyLayout, KeyValue},
			range::KeyRange,
		},
	},
};
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_sqlite::batch::values_placeholders;
use rusqlite::{Connection, Row, Transaction, params_from_iter, types::Value};
use tracing::instrument;

pub fn table_of(name: &str, operator: OperatorId) -> String {
	format!("operator_{}_{}", name.to_ascii_lowercase(), operator.0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Statement {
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

fn sql<K: Keyspace>(statement: Statement, operator: OperatorId, limit: Option<u64>) -> String {
	let key = (TypeId::of::<K>(), statement);
	if let Some(template) = TEMPLATES.read().get(&key) {
		return template.render(operator, limit);
	}
	let template = Template::of::<K>(statement);
	let rendered = template.render(operator, limit);
	TEMPLATES.write().entry(key).or_insert(template);
	rendered
}

pub fn create_table(spec: &KeyspaceSpec, operator: OperatorId) -> String {
	let mut sql = format!("CREATE TABLE \"{}\" (\n", table_of(spec.name, operator));
	for column in spec.columns {
		sql.push_str(&format!("\t\"{}\" {} NOT NULL,\n", column.name, sql_type(column.ty)));
	}
	if spec.columns.is_empty() {
		sql.push_str("\t\"unit\" INTEGER NOT NULL DEFAULT 0,\n");
	}
	let key = primary_key(spec.columns);
	sql.push_str(&format!("\t\"bytes\" BLOB NOT NULL,\n\tPRIMARY KEY ({key})\n) WITHOUT ROWID;"));
	sql
}

fn primary_key(columns: &[KeyColumn]) -> String {
	match columns.is_empty() {
		true => "\"unit\"".to_string(),
		false => columns.iter().map(|column| format!("\"{}\"", column.name)).collect::<Vec<_>>().join(", "),
	}
}

fn sql_type(ty: KeyColumnType) -> &'static str {
	match ty {
		KeyColumnType::U8 => "INTEGER",
		KeyColumnType::U64 | KeyColumnType::Blob16 | KeyColumnType::Blob24 => "BLOB",
	}
}

fn flip(direction: Direction, byte: u8) -> u8 {
	match direction {
		Direction::Asc => byte,
		Direction::Desc => !byte,
	}
}

fn flipped(direction: Direction, bytes: &[u8]) -> Vec<u8> {
	bytes.iter().map(|byte| flip(direction, *byte)).collect()
}

pub fn to_sql(value: KeyValue, direction: Direction) -> Value {
	match value {
		KeyValue::U8(v) => Value::Integer(i64::from(flip(direction, v))),
		KeyValue::U64(v) => Value::Blob(flipped(direction, &v.to_be_bytes())),
		KeyValue::Blob16(v) => Value::Blob(flipped(direction, &v)),
		KeyValue::Blob24(v) => Value::Blob(flipped(direction, &v)),
	}
}

pub fn from_sql(row: &Row<'_>, at: usize, column: &KeyColumn) -> Option<KeyValue> {
	match column.ty {
		KeyColumnType::U8 => row
			.get::<_, i64>(at)
			.ok()
			.and_then(|v| u8::try_from(v).ok())
			.map(|v| KeyValue::U8(flip(column.direction, v))),
		KeyColumnType::U64 => {
			let blob: Vec<u8> = row.get(at).ok()?;
			<[u8; 8]>::try_from(flipped(column.direction, &blob).as_slice())
				.ok()
				.map(|bytes| KeyValue::U64(u64::from_be_bytes(bytes)))
		}
		KeyColumnType::Blob16 => {
			let blob: Vec<u8> = row.get(at).ok()?;
			<[u8; 16]>::try_from(flipped(column.direction, &blob).as_slice()).ok().map(KeyValue::Blob16)
		}
		KeyColumnType::Blob24 => {
			let blob: Vec<u8> = row.get(at).ok()?;
			<[u8; 24]>::try_from(flipped(column.direction, &blob).as_slice()).ok().map(KeyValue::Blob24)
		}
	}
}

pub trait SqlKey: Keyspace {
	fn table(operator: OperatorId) -> String;

	fn bind_key(key: &Self::GroupedKey) -> Vec<Value>;

	fn read_key(row: &Row<'_>, at: usize) -> Option<Self::GroupedKey>;

	fn columns() -> &'static [KeyColumn];

	fn column_list() -> String;

	fn placeholders(from: usize) -> String;

	fn key_columns() -> String;

	fn key_values(from: usize) -> String;

	fn ordering(order: &str) -> String;

	fn key_in(rows: usize) -> String;
}

impl<K: Keyspace> SqlKey for K {
	fn table(operator: OperatorId) -> String {
		table_of(K::NAME, operator)
	}

	fn bind_key(key: &Self::GroupedKey) -> Vec<Value> {
		key.key_values()
			.into_iter()
			.zip(Self::columns())
			.map(|(value, column)| to_sql(value, column.direction))
			.collect()
	}

	fn read_key(row: &Row<'_>, at: usize) -> Option<Self::GroupedKey> {
		let mut values = Vec::with_capacity(Self::columns().len());
		for (offset, column) in Self::columns().iter().enumerate() {
			values.push(from_sql(row, at + offset, column)?);
		}
		<Self::GroupedKey as KeyLayout>::from_key_values(&values)
	}

	fn columns() -> &'static [KeyColumn] {
		<Self::GroupedKey as KeyLayout>::COLUMNS
	}

	fn column_list() -> String {
		Self::columns().iter().map(|column| format!("\"{}\"", column.name)).collect::<Vec<_>>().join(", ")
	}

	fn placeholders(from: usize) -> String {
		(0..Self::columns().len()).map(|at| format!("?{}", from + at)).collect::<Vec<_>>().join(", ")
	}

	fn key_columns() -> String {
		match Self::columns().is_empty() {
			true => String::new(),
			false => format!("{}, ", Self::column_list()),
		}
	}

	fn key_values(from: usize) -> String {
		match Self::columns().is_empty() {
			true => String::new(),
			false => format!("{}, ", Self::placeholders(from)),
		}
	}

	fn ordering(order: &str) -> String {
		match Self::columns().is_empty() {
			true => String::new(),
			false => format!(
				" ORDER BY {}",
				Self::columns()
					.iter()
					.map(|column| format!("\"{}\" {}", column.name, order))
					.collect::<Vec<_>>()
					.join(", ")
			),
		}
	}

	fn key_in(rows: usize) -> String {
		match Self::columns().is_empty() {
			true => String::new(),
			false => format!(
				" WHERE ({}) IN (VALUES {})",
				Self::column_list(),
				values_placeholders(rows, Self::columns().len())
			),
		}
	}
}

pub const WRITE_CHUNK: usize = 100;

#[instrument(name = "store::operator::persistent::sqlite::set_chunked", level = "debug", skip_all, fields(row_count = rows.len()))]
pub fn set_chunked<K: Keyspace>(txn: &Transaction, operator: OperatorId, rows: &[(K::GroupedKey, Vec<u8>)]) {
	if rows.is_empty() {
		return;
	}
	let bind = |row: &(K::GroupedKey, Vec<u8>), params: &mut Vec<Value>| {
		params.extend(K::bind_key(&row.0));
		params.push(Value::Blob(row.1.clone()));
	};
	let mut chunks = rows.chunks_exact(WRITE_CHUNK);
	let chunk_sql = sql::<K>(Statement::Set(WRITE_CHUNK), operator, None);
	for full in chunks.by_ref() {
		let mut params = Vec::with_capacity(WRITE_CHUNK * (K::columns().len() + 1));
		for row in full {
			bind(row, &mut params);
		}
		txn.prepare_cached(&chunk_sql)
			.expect("chunked operator state write could not be prepared")
			.execute(params_from_iter(params))
			.expect("chunked operator state write failed");
	}
	let rest = chunks.remainder();
	if rest.is_empty() {
		return;
	}
	let rest_sql = sql::<K>(Statement::Set(rest.len()), operator, None);
	let mut params = Vec::with_capacity(rest.len() * (K::columns().len() + 1));
	for row in rest {
		bind(row, &mut params);
	}
	txn.prepare_cached(&rest_sql)
		.expect("operator state write could not be prepared")
		.execute(params_from_iter(params))
		.expect("operator state write failed");
}

#[instrument(name = "store::operator::persistent::sqlite::remove_chunked", level = "debug", skip_all, fields(key_count = keys.len()))]
pub fn remove_chunked<K: Keyspace>(txn: &Transaction, operator: OperatorId, keys: &[K::GroupedKey]) {
	if keys.is_empty() {
		return;
	}
	let bind = |key: &K::GroupedKey, params: &mut Vec<Value>| {
		params.extend(K::bind_key(key));
	};
	let mut chunks = keys.chunks_exact(WRITE_CHUNK);
	let chunk_sql = sql::<K>(Statement::Remove(WRITE_CHUNK), operator, None);
	for full in chunks.by_ref() {
		let mut params = Vec::with_capacity(WRITE_CHUNK * K::columns().len());
		for row in full {
			bind(row, &mut params);
		}
		txn.prepare_cached(&chunk_sql)
			.expect("chunked operator state delete could not be prepared")
			.execute(params_from_iter(params))
			.expect("chunked operator state delete failed");
	}
	let rest = chunks.remainder();
	if rest.is_empty() {
		return;
	}
	let rest_sql = sql::<K>(Statement::Remove(rest.len()), operator, None);
	let mut params = Vec::with_capacity(rest.len() * K::columns().len());
	for row in rest {
		bind(row, &mut params);
	}
	txn.prepare_cached(&rest_sql)
		.expect("operator state delete could not be prepared")
		.execute(params_from_iter(params))
		.expect("operator state delete failed");
}

pub const READ_CHUNK: usize = 100;

pub fn get<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	keys: &[K::GroupedKey],
) -> Vec<(K::GroupedKey, Vec<u8>)> {
	let mut out = Vec::with_capacity(keys.len());
	for chunk in keys.chunks(READ_CHUNK) {
		let sql = sql::<K>(Statement::GetBatch(chunk.len()), operator, None);
		let mut params = Vec::with_capacity(chunk.len() * K::columns().len());
		for key in chunk {
			params.extend(K::bind_key(key));
		}
		let mut stmt = conn.prepare_cached(&sql).expect("operator state batch get could not be prepared");
		let mut rows = stmt.query(params_from_iter(params)).expect("operator state batch get failed");
		while let Some(row) = rows.next().expect("operator state batch get row failed") {
			let key = K::read_key(row, 0)
				.expect("an operator state row does not decode as its own key layout");
			let bytes: Vec<u8> = row.get(K::columns().len()).expect("operator state read failed");
			out.push((key, bytes));
		}
	}
	out
}

pub fn sizes_batch<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	keys: &[K::GroupedKey],
) -> Vec<(K::GroupedKey, u64)> {
	let mut out = Vec::with_capacity(keys.len());
	for chunk in keys.chunks(READ_CHUNK) {
		let sql = sql::<K>(Statement::Sizes(chunk.len()), operator, None);
		let mut params = Vec::with_capacity(chunk.len() * K::columns().len());
		for key in chunk {
			params.extend(K::bind_key(key));
		}
		let mut stmt = conn.prepare_cached(&sql).expect("operator state batch sizes could not be prepared");
		let mut rows = stmt.query(params_from_iter(params)).expect("operator state batch sizes failed");
		while let Some(row) = rows.next().expect("operator state batch sizes row failed") {
			let key = K::read_key(row, 0)
				.expect("an operator state row does not decode as its own key layout");
			let size: Option<i64> =
				row.get(K::columns().len()).expect("operator state payload size could not be read");
			out.push((key, size.expect("operator state payload is not a blob") as u64));
		}
	}
	out
}

fn bound_clause<K: Keyspace>(bound: Bound<()>, op_included: &str, op_excluded: &str, from: usize) -> String {
	if K::columns().is_empty() {
		return String::new();
	}
	match bound {
		Bound::Unbounded => String::new(),
		Bound::Included(_) => {
			format!(" AND ({}) {} ({})", K::column_list(), op_included, K::placeholders(from))
		}
		Bound::Excluded(_) => {
			format!(" AND ({}) {} ({})", K::column_list(), op_excluded, K::placeholders(from))
		}
	}
}

fn bound_key<K: Keyspace>(bound: Bound<&K::GroupedKey>) -> Option<&K::GroupedKey> {
	match bound {
		Bound::Unbounded => None,
		Bound::Included(key) | Bound::Excluded(key) => Some(key),
	}
}

fn slots(count: usize, from: usize) -> String {
	(0..count).map(|at| format!("?{}", from + at)).collect::<Vec<_>>().join(", ")
}

fn group_column<K: Keyspace>() -> &'static KeyColumn {
	K::columns().first().expect("a group scoped keyspace must lead its key layout with the group column")
}

fn group_clause<K: Keyspace>(groups: usize, from: usize) -> String {
	format!(" AND \"{}\" IN ({})", group_column::<K>().name, slots(groups, from))
}

fn bind_groups<K: Keyspace>(groups: &[GroupId]) -> Vec<Value> {
	let direction = group_column::<K>().direction;
	groups.iter().map(|group| to_sql(KeyValue::Blob24(*group.as_bytes()), direction)).collect()
}

fn suffix_width<K: Keyspace>() -> usize {
	K::columns().len().saturating_sub(1)
}

fn suffix_list<K: Keyspace>() -> String {
	K::columns()[1..].iter().map(|column| format!("\"{}\"", column.name)).collect::<Vec<_>>().join(", ")
}

fn suffix_clause<K: Keyspace>(
	bound: Bound<&K::GroupedKey>,
	op_included: &str,
	op_excluded: &str,
	from: usize,
) -> String {
	let width = suffix_width::<K>();
	if width == 0 {
		return String::new();
	}
	match bound {
		Bound::Unbounded => String::new(),
		Bound::Included(_) => {
			format!(" AND ({}) {} ({})", suffix_list::<K>(), op_included, slots(width, from))
		}
		Bound::Excluded(_) => {
			format!(" AND ({}) {} ({})", suffix_list::<K>(), op_excluded, slots(width, from))
		}
	}
}

fn bind_suffix<K: Keyspace>(key: &K::GroupedKey) -> Vec<Value> {
	let mut values = K::bind_key(key);
	values.split_off(1)
}

fn bounded<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	range: &KeyRange<K::GroupedKey>,
	limit: u64,
	order: &'static str,
) -> Vec<(K::GroupedKey, Vec<u8>)> {
	let width = K::columns().len();
	let statement = Statement::Bounded(range.start.as_ref().map(|_| ()), range.end.as_ref().map(|_| ()), order);
	let sql = sql::<K>(statement, operator, Some(limit));
	let mut params = Vec::new();
	if !K::columns().is_empty() {
		for bound in [range.start.as_ref(), range.end.as_ref()] {
			if let Some(key) = bound_key::<K>(bound) {
				params.extend(K::bind_key(key));
			}
		}
	}
	let mut stmt = conn.prepare_cached(&sql).expect("operator state range could not be prepared");
	let mut rows = stmt.query(params_from_iter(params)).expect("operator state range failed");
	let mut out = Vec::new();
	while let Some(row) = rows.next().expect("operator state range row failed") {
		let key = K::read_key(row, 0).expect("an operator state row does not decode as its own key layout");
		let bytes: Vec<u8> = row.get(width).expect("operator state read failed");
		out.push((key, bytes));
	}
	out
}

pub fn keys_after<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	after: Option<&K::GroupedKey>,
	limit: u64,
) -> Vec<K::GroupedKey> {
	let statement = Statement::KeysAfter(after.map_or(Bound::Unbounded, |_| Bound::Excluded(())));
	let sql = sql::<K>(statement, operator, Some(limit));
	let mut params = Vec::new();
	if let Some(key) = after
		&& !K::columns().is_empty()
	{
		params.extend(K::bind_key(key));
	}
	let mut stmt = conn.prepare_cached(&sql).expect("operator state key scan could not be prepared");
	let mut rows = stmt.query(params_from_iter(params)).expect("operator state key scan failed");
	let mut out = Vec::new();
	while let Some(row) = rows.next().expect("operator state key scan row failed") {
		out.push(K::read_key(row, 0).expect("an operator state row does not decode as its own key layout"));
	}
	out
}

pub fn range<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	range: &KeyRange<K::GroupedKey>,
	limit: u64,
) -> Vec<(K::GroupedKey, Vec<u8>)> {
	bounded::<K>(conn, operator, range, limit, "ASC")
}

pub fn last<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	range: &KeyRange<K::GroupedKey>,
	limit: u64,
) -> Vec<(K::GroupedKey, Vec<u8>)> {
	bounded::<K>(conn, operator, range, limit, "DESC")
}

pub fn range_in<K: Keyspace>(
	conn: &Connection,
	operator: OperatorId,
	groups: &[GroupId],
	range: &KeyRange<K::GroupedKey>,
	limit: u64,
	order: &str,
) -> Vec<(K::GroupedKey, Vec<u8>)> {
	let width = K::columns().len();
	let suffix = suffix_width::<K>();
	let mut at = 1;
	let groups_clause = group_clause::<K>(groups.len(), at);
	at += groups.len();
	let start = suffix_clause::<K>(range.start.as_ref(), ">=", ">", at);
	if bound_key::<K>(range.start.as_ref()).is_some() {
		at += suffix;
	}
	let end = suffix_clause::<K>(range.end.as_ref(), "<=", "<", at);
	let sql = format!(
		"SELECT {}\"bytes\" FROM \"{}\" WHERE 1{}{}{}{} LIMIT {}",
		K::key_columns(),
		K::table(operator),
		groups_clause,
		start,
		end,
		K::ordering(order),
		limit as i64
	);
	let mut params = Vec::new();
	params.extend(bind_groups::<K>(groups));
	if suffix > 0 {
		for bound in [range.start.as_ref(), range.end.as_ref()] {
			if let Some(key) = bound_key::<K>(bound) {
				params.extend(bind_suffix::<K>(key));
			}
		}
	}
	let mut stmt = conn.prepare_cached(&sql).expect("operator state group range could not be prepared");
	let mut rows = stmt.query(params_from_iter(params)).expect("operator state group range failed");
	let mut out = Vec::new();
	while let Some(row) = rows.next().expect("operator state group range row failed") {
		let key = K::read_key(row, 0).expect("an operator state row does not decode as its own key layout");
		let bytes: Vec<u8> = row.get(width).expect("operator state read failed");
		out.push((key, bytes));
	}
	out
}

pub fn census<K: Keyspace>(conn: &Connection, operator: OperatorId) -> (u64, u64) {
	let sql = sql::<K>(Statement::Census, operator, None);
	let mut stmt = conn.prepare_cached(&sql).expect("operator state census could not be prepared");
	let (keys, bytes, foreign): (i64, i64, i64) = stmt
		.query_row([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
		.expect("operator state census failed");
	assert_eq!(foreign, 0, "operator state payload is not a blob");
	(keys as u64, bytes as u64)
}

pub fn clear<K: Keyspace>(txn: &Transaction, operator: OperatorId) {
	txn.prepare_cached(&sql::<K>(Statement::Clear, operator, None))
		.expect("operator state drop could not be prepared")
		.execute([])
		.expect("operator state drop failed");
}

pub fn forget_group<K: Keyspace>(txn: &Transaction, operator: OperatorId, group: GroupId) -> (u64, u64) {
	let statement = format!(
		r#"DELETE FROM "{}" WHERE "{}" = ?1 RETURNING LENGTH("bytes")"#,
		table_of(K::NAME, operator),
		group_column::<K>().name
	);
	let mut statement = txn.prepare_cached(&statement).expect("operator state group forget could not be prepared");
	let mut rows = statement
		.query(params_from_iter(bind_groups::<K>(from_ref(&group))))
		.expect("operator state group forget failed");
	let (mut keys, mut value_bytes) = (0u64, 0u64);
	while let Some(row) = rows.next().expect("operator state group forget failed") {
		let length: i64 = row.get(0).expect("operator state payload size could not be read");
		keys += 1;
		value_bytes += length as u64;
	}
	(keys, value_bytes)
}

pub fn occupied<K: Keyspace>(conn: &Connection, operator: OperatorId) -> bool {
	conn.prepare_cached(&sql::<K>(Statement::Occupied, operator, None))
		.expect("operator state occupancy could not be prepared")
		.query_row([], |row| row.get(0))
		.expect("operator state occupancy check failed")
}

#[cfg(test)]
mod tests;
