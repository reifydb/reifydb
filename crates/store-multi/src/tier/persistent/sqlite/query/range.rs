// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

pub(crate) fn build_range_current_sql_row(
	table_name: &str,
	lower: Bound<()>,
	upper: Bound<()>,
	descending: bool,
	limit: i64,
) -> String {
	let mut sql = format!("SELECT key, version, value FROM \"{}\" WHERE 1=1", table_name);
	match lower {
		Bound::Included(()) => sql.push_str(" AND key >= ?"),
		Bound::Excluded(()) => sql.push_str(" AND key > ?"),
		Bound::Unbounded => {}
	}
	match upper {
		Bound::Included(()) => sql.push_str(" AND key <= ?"),
		Bound::Excluded(()) => sql.push_str(" AND key < ?"),
		Bound::Unbounded => {}
	}
	sql.push_str(" AND value IS NOT NULL AND version <= ?");
	if descending {
		sql.push_str(&format!(" ORDER BY key DESC LIMIT {limit}"));
	} else {
		sql.push_str(&format!(" ORDER BY key ASC LIMIT {limit}"));
	}
	sql
}

pub(crate) fn build_range_current_sql_partitioned(
	table_name: &str,
	lower: Bound<()>,
	upper: Bound<()>,
	descending: bool,
	limit: i64,
) -> String {
	let mut sql = format!("SELECT partition, row, version, value FROM \"{}\" WHERE 1=1", table_name);
	match lower {
		Bound::Included(()) => sql.push_str(" AND (partition, row) >= (?, ?)"),
		Bound::Excluded(()) => sql.push_str(" AND (partition, row) > (?, ?)"),
		Bound::Unbounded => {}
	}
	match upper {
		Bound::Included(()) => sql.push_str(" AND (partition, row) <= (?, ?)"),
		Bound::Excluded(()) => sql.push_str(" AND (partition, row) < (?, ?)"),
		Bound::Unbounded => {}
	}
	sql.push_str(" AND value IS NOT NULL AND version <= ?");
	if descending {
		sql.push_str(&format!(" ORDER BY partition DESC, row DESC LIMIT {limit}"));
	} else {
		sql.push_str(&format!(" ORDER BY partition ASC, row ASC LIMIT {limit}"));
	}
	sql
}

pub(crate) fn build_newest_current_sql_partitioned(table_name: &str, partitions: usize) -> String {
	let asked = vec!["(?)"; partitions].join(", ");
	format!("SELECT t.partition, t.row, t.version, t.value FROM (VALUES {asked}) AS asked \
		 CROSS JOIN \"{table_name}\" AS t \
		 WHERE t.partition = asked.column1 AND t.row = (\
		 SELECT row FROM \"{table_name}\" \
		 WHERE partition = asked.column1 AND value IS NOT NULL AND version <= ? \
		 ORDER BY row ASC LIMIT 1)")
}

pub(crate) fn build_range_current_sql_partitioned_exact(
	table_name: &str,
	lower_row: Bound<()>,
	upper_row: Bound<()>,
	descending: bool,
	limit: i64,
) -> String {
	let mut sql = format!(
		"SELECT partition, row, version, value FROM \"{}\" \
		 WHERE partition = ?",
		table_name
	);
	match lower_row {
		Bound::Included(()) => sql.push_str(" AND row >= ?"),
		Bound::Excluded(()) => sql.push_str(" AND row > ?"),
		Bound::Unbounded => {}
	}
	match upper_row {
		Bound::Included(()) => sql.push_str(" AND row <= ?"),
		Bound::Excluded(()) => sql.push_str(" AND row < ?"),
		Bound::Unbounded => {}
	}
	sql.push_str(" AND value IS NOT NULL AND version <= ?");
	if descending {
		sql.push_str(&format!(" ORDER BY row DESC LIMIT {limit}"));
	} else {
		sql.push_str(&format!(" ORDER BY row ASC LIMIT {limit}"));
	}
	sql
}

pub(crate) fn build_range_current_sql(
	table_name: &str,
	start: Bound<()>,
	end: Bound<()>,
	descending: bool,
	limit: i64,
) -> String {
	let mut sql = format!("SELECT key, version, value FROM \"{}\" WHERE 1=1", table_name);
	match start {
		Bound::Included(()) => sql.push_str(" AND key >= ?"),
		Bound::Excluded(()) => sql.push_str(" AND key > ?"),
		Bound::Unbounded => {}
	}
	match end {
		Bound::Included(()) => sql.push_str(" AND key <= ?"),
		Bound::Excluded(()) => sql.push_str(" AND key < ?"),
		Bound::Unbounded => {}
	}
	sql.push_str(" AND value IS NOT NULL AND version <= ?");
	if descending {
		sql.push_str(&format!(" ORDER BY key DESC LIMIT {limit}"));
	} else {
		sql.push_str(&format!(" ORDER BY key ASC LIMIT {limit}"));
	}
	sql
}

pub(crate) fn build_range_current_sql_series(
	table_name: &str,
	lower: Bound<()>,
	upper: Bound<()>,
	descending: bool,
	limit: i64,
) -> String {
	let mut sql = format!("SELECT variant_tag, key, sequence, version, value FROM \"{}\" WHERE 1=1", table_name);
	match lower {
		Bound::Included(()) => sql.push_str(" AND (variant_tag, key, sequence) >= (?, ?, ?)"),
		Bound::Excluded(()) => sql.push_str(" AND (variant_tag, key, sequence) > (?, ?, ?)"),
		Bound::Unbounded => {}
	}
	match upper {
		Bound::Included(()) => sql.push_str(" AND (variant_tag, key, sequence) <= (?, ?, ?)"),
		Bound::Excluded(()) => sql.push_str(" AND (variant_tag, key, sequence) < (?, ?, ?)"),
		Bound::Unbounded => {}
	}
	sql.push_str(" AND value IS NOT NULL AND version <= ?");
	if descending {
		sql.push_str(&format!(" ORDER BY variant_tag DESC, key DESC, sequence DESC LIMIT {limit}"));
	} else {
		sql.push_str(&format!(" ORDER BY variant_tag ASC, key ASC, sequence ASC LIMIT {limit}"));
	}
	sql
}

pub(crate) fn build_range_current_sql_partitioned_series(
	table_name: &str,
	lower: Bound<()>,
	upper: Bound<()>,
	descending: bool,
	limit: i64,
) -> String {
	let mut sql = format!(
		"SELECT partition, variant_tag, key, sequence, version, value FROM \"{}\" WHERE 1=1",
		table_name
	);
	match lower {
		Bound::Included(()) => sql.push_str(" AND (partition, variant_tag, key, sequence) >= (?, ?, ?, ?)"),
		Bound::Excluded(()) => sql.push_str(" AND (partition, variant_tag, key, sequence) > (?, ?, ?, ?)"),
		Bound::Unbounded => {}
	}
	match upper {
		Bound::Included(()) => sql.push_str(" AND (partition, variant_tag, key, sequence) <= (?, ?, ?, ?)"),
		Bound::Excluded(()) => sql.push_str(" AND (partition, variant_tag, key, sequence) < (?, ?, ?, ?)"),
		Bound::Unbounded => {}
	}
	sql.push_str(" AND value IS NOT NULL AND version <= ?");
	if descending {
		sql.push_str(&format!(" ORDER BY partition DESC, variant_tag DESC, key DESC, \
			 sequence DESC LIMIT {limit}"));
	} else {
		sql.push_str(&format!(" ORDER BY partition ASC, variant_tag ASC, key ASC, \
			 sequence ASC LIMIT {limit}"));
	}
	sql
}
