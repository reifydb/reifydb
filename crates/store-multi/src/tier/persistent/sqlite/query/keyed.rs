// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sqlite::batch::values_placeholders;

fn column_list(columns: &[&str]) -> String {
	columns.join(", ")
}

fn column_tuple(columns: &[&str]) -> String {
	format!("({})", column_list(columns))
}

fn placeholder_tuple(count: usize) -> String {
	let mut out = String::with_capacity(count.saturating_mul(3) + 2);
	out.push('(');
	for i in 0..count {
		if i > 0 {
			out.push_str(", ");
		}
		out.push('?');
	}
	out.push(')');
	out
}

fn build_keyed_predicate(columns: &[&str], key_count: usize) -> String {
	let mut out = String::new();
	for i in 0..key_count {
		if i > 0 {
			out.push_str(" OR ");
		}
		out.push('(');
		for (c, column) in columns.iter().enumerate() {
			if c > 0 {
				out.push_str(" AND ");
			}
			out.push_str(column);
			out.push_str(" = ?");
		}
		out.push(')');
	}
	out
}

pub(crate) fn build_upsert_current_sql_keyed(table_name: &str, columns: &[&str]) -> String {
	format!(
		"INSERT INTO \"{0}\" ({1}, version, value, updated_at) VALUES {2} \
		 ON CONFLICT{3} DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version",
		table_name,
		column_list(columns),
		placeholder_tuple(columns.len() + 3),
		column_tuple(columns)
	)
}

pub(crate) fn build_chunked_upsert_sql_keyed(table_name: &str, columns: &[&str], chunk: usize) -> String {
	format!(
		"INSERT INTO \"{0}\" ({1}, version, value, updated_at) VALUES {2} \
		 ON CONFLICT{3} DO UPDATE SET \
		     version = excluded.version, \
		     value = excluded.value, \
		     updated_at = excluded.updated_at \
		 WHERE excluded.version >= \"{0}\".version \
		 RETURNING {1}",
		table_name,
		column_list(columns),
		values_placeholders(chunk, columns.len() + 3),
		column_tuple(columns)
	)
}

pub(crate) fn build_delete_current_sql_keyed(
	table_name: &str,
	columns: &[&str],
	key_count: usize,
	returning: bool,
) -> String {
	let suffix = if returning {
		format!(" RETURNING {}", column_list(columns))
	} else {
		String::new()
	};
	format!(
		"DELETE FROM \"{}\" WHERE ({}) AND version <= ?{}",
		table_name,
		build_keyed_predicate(columns, key_count),
		suffix
	)
}

pub(crate) fn build_current_keys_sql_keyed(table_name: &str, columns: &[&str], has_cursor: bool, limit: i64) -> String {
	if has_cursor {
		format!(
			"SELECT {1} FROM \"{0}\" WHERE {2} > {3} ORDER BY {1} LIMIT {4}",
			table_name,
			column_list(columns),
			column_tuple(columns),
			placeholder_tuple(columns.len()),
			limit
		)
	} else {
		format!("SELECT {1} FROM \"{0}\" ORDER BY {1} LIMIT {2}", table_name, column_list(columns), limit)
	}
}

pub(crate) fn build_get_current_sql_keyed(table_name: &str, columns: &[&str], key_count: usize) -> String {
	format!(
		"SELECT {1}, version, value FROM \"{0}\" WHERE {2}",
		table_name,
		column_list(columns),
		build_keyed_predicate(columns, key_count)
	)
}

pub(crate) fn build_expired_keys_sql_keyed(
	table_name: &str,
	columns: &[&str],
	has_cursor: bool,
	limit: usize,
) -> String {
	let list = column_list(columns);
	let mut sql = format!(
		"SELECT {1}, updated_at FROM \"{0}\" \
		 WHERE value IS NOT NULL AND updated_at IS NOT NULL AND updated_at < ?1",
		table_name, list
	);
	if has_cursor {
		sql.push_str(&format!(
			" AND (updated_at > ?2 OR (updated_at = ?2 AND {} > {}))",
			column_tuple(columns),
			placeholder_tuple(columns.len())
		));
	}
	sql.push_str(&format!(" ORDER BY updated_at, {} LIMIT {}", list, limit));
	sql
}
