// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rusqlite::Connection;

use super::sweep_connection_cache;

#[test]
fn sweep_resets_hit_and_miss_counters_but_not_used() {
	let conn = Connection::open_in_memory().expect("open in-memory db");
	conn.execute_batch(
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT); \
		 INSERT INTO t VALUES (1, 'a'), (2, 'b');",
	)
	.expect("seed table");
	let count: i64 = conn.query_row("SELECT COUNT(*) FROM t", [], |row| row.get(0)).expect("count");
	assert_eq!(count, 2);

	let first = sweep_connection_cache(&conn);
	assert!(
		first.hits.as_u64() + first.misses.as_u64() > 0,
		"reading a table must touch the page cache, got {first:?}"
	);
	assert!(first.used.as_bytes() > 0, "pages held by the connection must report as used");

	let second = sweep_connection_cache(&conn);
	assert_eq!(second.hits.as_u64(), 0, "hits must have been taken by the first sweep");
	assert_eq!(second.misses.as_u64(), 0, "misses must have been taken by the first sweep");
	assert!(second.used.as_bytes() > 0, "used is instantaneous and must not be reset by sweeping");
}
