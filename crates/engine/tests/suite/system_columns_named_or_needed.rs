// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::row_values};
use reifydb_value::{
	params::Params,
	value::{Value, identity::IdentityId, row_number::RowNumber, system_columns::SystemColumn},
};

fn seeded() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, kind: utf8 }");
	t.command("INSERT test::t [{ id: 1, kind: 'a' }, { id: 2, kind: 'b' }]");
	t
}

fn stamped() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE TABLE test::s { id: int32, kind: utf8 } WITH { partition: { by: { kind } }, time: processing }",
	);
	t.command("INSERT test::s [{ id: 1, kind: 'a' }, { id: 2, kind: 'a' }]");
	t
}

fn query_internal(t: &TestEngine, rql: &str) -> Vec<ResultSet> {
	let result = t.begin_query(IdentityId::system()).unwrap().rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.result_sets
}

fn only_result_set(result_sets: &[ResultSet]) -> &ResultSet {
	assert_eq!(result_sets.len(), 1, "one statement answers with exactly one result set");
	&result_sets[0]
}

fn ids(result_set: &ResultSet) -> Vec<i32> {
	result_set.rows().map(|row| row.get::<i32>("id").unwrap().unwrap()).collect()
}

#[track_caller]
fn assert_rownum_without_other_unnamed_system_columns(t: &TestEngine, rql: &str) {
	let internal = query_internal(t, rql);
	let full = only_result_set(&internal);
	assert!(
		!system_values(&full, SystemColumn::Time).is_empty(),
		"`{rql}` must build #time inside, or its absence below proves nothing"
	);
	assert!(
		!system_values(&full, SystemColumn::Partitions).is_empty(),
		"`{rql}` must build #partition inside, or its absence below proves nothing"
	);
	assert!(
		!system_values(&full, SystemColumn::CommitVersion).is_empty(),
		"`{rql}` must build #commit_version inside, or its absence below proves nothing"
	);

	let result_sets = t.query(rql);
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![2, 1], "the edge must keep the scan's rows in the scan's order, newest first");
	assert_eq!(row_numbers(&result_set), &[RowNumber(2), RowNumber(1)], "`{rql}` must carry #rownum, named or not");
	assert!(result_set.to_string().contains("#rownum"), "`{rql}` must print its #rownum column:\n{result_set}");
	assert!(
		system_values(&result_set, SystemColumn::Time).is_empty(),
		"`{rql}` never names #time, so it must not carry it"
	);
	assert!(
		system_values(&result_set, SystemColumn::Partitions).is_empty(),
		"`{rql}` never names #partition, so it must not carry it"
	);
	assert!(
		system_values(&result_set, SystemColumn::CommitVersion).is_empty(),
		"`{rql}` never names #commit_version, so it must not carry it"
	);
}

#[test]
fn a_plain_query_carries_rownum_but_no_other_unnamed_system_column() {
	// #rownum is always sent; every other # column the scan builds must stop at the edge unless named.
	let t = stamped();
	assert_rownum_without_other_unnamed_system_columns(&t, "FROM test::s");
}

#[test]
fn a_map_carries_rownum_but_no_other_unnamed_system_column() {
	// Map forwards only #rownum and the system columns a node above names, so the unnamed ones stop at the map
	// itself.
	let t = stamped();
	let rql = "FROM test::s | map { id }";
	let internal = query_internal(&t, rql);
	let full = only_result_set(&internal);
	for column in [SystemColumn::Time, SystemColumn::Partitions, SystemColumn::CommitVersion] {
		assert!(
			system_values(&full, column).is_empty(),
			"`{rql}` never names {column}, so the map must not forward it"
		);
	}
	let result_sets = t.query(rql);
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![2, 1], "the edge must keep the scan's rows in the scan's order, newest first");
	assert_eq!(row_numbers(&result_set), &[RowNumber(2), RowNumber(1)], "`{rql}` must carry #rownum, named or not");
}

#[test]
fn returning_a_plain_column_carries_the_written_rows_rownum() {
	// Passthrough returning must carry the written rows' #rownum, never other unnamed # columns.
	let t = seeded();
	let rql = "INSERT test::t [{ id: 3, kind: 'c' }] RETURNING { id }";
	let result_sets = t.command(rql);
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![3], "returning must still answer with the written row");
	assert_eq!(row_numbers(&result_set), &[RowNumber(3)], "`{rql}` must carry the written row's #rownum");
	assert!(result_set.to_string().contains("#rownum"), "`{rql}` must print its #rownum column:\n{result_set}");
	assert!(
		system_values(&result_set, SystemColumn::Time).is_empty(),
		"`{rql}` never names #time, so it must not carry it"
	);
}

#[test]
fn returning_an_expression_carries_the_updated_rows_rownum() {
	// Evaluating returning must carry the updated rows' #rownum, never other unnamed # columns.
	let t = seeded();
	let rql = "UPDATE test::t { kind: 'z' } FILTER { id == 2 } RETURNING { id, twice: id * 2 }";
	let result_sets = t.command(rql);
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![2], "returning must still answer with the updated row");
	assert_eq!(row_numbers(&result_set), &[RowNumber(2)], "`{rql}` must carry the updated row's #rownum");
	assert!(result_set.to_string().contains("#rownum"), "`{rql}` must print its #rownum column:\n{result_set}");
	assert!(
		system_values(&result_set, SystemColumn::Time).is_empty(),
		"`{rql}` never names #time, so it must not carry it"
	);
}

#[test]
fn a_query_that_names_rownum_carries_it() {
	// A filter on #rownum must still see the scan's row numbers, and the result keeps them.
	let t = seeded();
	let result_sets = t.query("FROM test::t | filter { #rownum > 1 }");
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![2], "the filter must read the real row numbers");
	assert!(
		result_set.layout.position(SystemColumn::RowNumbers.name()).is_some(),
		"a query that names #rownum must carry it"
	);
	assert_eq!(row_numbers(&result_set), &[RowNumber(2)], "the carried row number must be the row's own");
}

#[test]
fn a_query_that_sorts_by_rownum_carries_it() {
	// A sort key is a reference too; without the mark the sort reads no row numbers.
	let t = seeded();
	let result_sets = t.query("FROM test::t | sort { #rownum:DESC }");
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![2, 1], "the sort must order by the real row numbers");
	assert_eq!(row_numbers(&result_set), &[RowNumber(2), RowNumber(1)], "the sorted rows keep their own numbers");
}

#[test]
fn commit_version_from_a_ringbuffer_fails_at_planning() {
	// An empty ringbuffer never evaluates the filter, so only a planning-time check reports the missing column.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::r { id: int32 } WITH { capacity: 10 }");
	let err = t.query_err("FROM test::r | filter { #commit_version > 0 }");
	assert!(err.contains("QUERY_001"), "a system column the source lacks is a column not found, got {err}");
	assert!(err.contains("ringbuffers have no #commit_version"), "the note must say why, got {err}");
}

#[test]
fn commit_version_from_a_filled_ringbuffer_carries_the_note() {
	// With rows the evaluator would also fail, but without the note naming why.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::r { id: int32 } WITH { capacity: 10 }");
	t.command("INSERT test::r [{ id: 1 }]");
	let err = t.query_err("FROM test::r | map { v: #commit_version }");
	assert!(err.contains("QUERY_001"), "a system column the source lacks is a column not found, got {err}");
	assert!(err.contains("ringbuffers have no #commit_version"), "the note must say why, got {err}");
}

#[test]
fn update_and_delete_still_address_their_rows() {
	// Update and delete address rows by #rownum; a scan that drops it unnamed fails them with a missing row number.
	let t = seeded();
	t.command("UPDATE test::t { kind: 'z' } FILTER { id == 1 }");
	t.command("DELETE test::t FILTER { id == 2 }");
	let result_sets = t.query("FROM test::t");
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![1], "delete must remove exactly the filtered row");
	let kinds: Vec<String> = result_set.rows().map(|row| row.get::<String>("kind").unwrap().unwrap()).collect();
	assert_eq!(kinds, vec!["z".to_string()], "update must change exactly the filtered row");
}

#[test]
fn update_and_delete_on_a_partitioned_table_still_address_their_rows() {
	// A partitioned row key also needs #partition; without it update and delete report a missing partition address.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::p { id: int32, region: utf8, n: int32 } WITH { partition: { by: { region } } }");
	t.command("INSERT test::p [{ id: 1, region: 'eu', n: 1 }, { id: 2, region: 'us', n: 2 }]");
	t.command("INSERT test::p [{ id: 3, region: 'eu', n: 3 }]");
	t.command("UPDATE test::p { n: 10 } FILTER { id == 1 }");
	t.command("DELETE test::p FILTER { id == 3 }");
	let result_sets = t.query("FROM test::p | sort { id:ASC }");
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![1, 2], "delete must remove exactly the filtered row");
	let ns: Vec<i32> = result_set.rows().map(|row| row.get::<i32>("n").unwrap().unwrap()).collect();
	assert_eq!(ns, vec![10, 2], "update must change exactly the filtered row");
}

#[test]
fn update_and_delete_on_a_ringbuffer_still_address_their_rows() {
	// A ringbuffer addresses rows by #rownum like a table does, through its own write path.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE RINGBUFFER test::r { id: int32, n: int32 } WITH { capacity: 10 }");
	t.command("INSERT test::r [{ id: 1, n: 1 }, { id: 2, n: 2 }, { id: 3, n: 3 }]");
	t.command("UPDATE test::r { n: 10 } FILTER { id == 1 }");
	t.command("DELETE test::r FILTER { id == 3 }");
	let result_sets = t.query("FROM test::r | sort { id:ASC }");
	let result_set = only_result_set(&result_sets);
	assert_eq!(ids(result_set), vec![1, 2], "delete must remove exactly the filtered row");
	let ns: Vec<i32> = result_set.rows().map(|row| row.get::<i32>("n").unwrap().unwrap()).collect();
	assert_eq!(ns, vec![10, 2], "update must change exactly the filtered row");
}

#[test]
fn queue_claim_keeps_the_row_numbers_of_the_claimed_items() {
	// Claimed items are stored rows; dropping their row numbers leaves ack and kill nothing to address.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE QUEUE test::jobs { id: int32 } WITH { fifo: {} }");
	t.command("INSERT test::jobs [{ id: 1 }, { id: 2 }]");
	let result_sets = t.command(r#"CALL queue::claim("w1", "test::jobs", 2, duration::seconds(30))"#);
	let result_set = only_result_set(&result_sets);
	assert_eq!(result_set.row_count(), 2, "both items must be claimed");
	assert!(
		result_set.layout.position(SystemColumn::RowNumbers.name()).is_some(),
		"a claim result must carry the items' row numbers"
	);
	let mut claimed: Vec<u64> = row_numbers(&result_set).iter().map(|row| row.value()).collect();
	claimed.sort();
	assert_eq!(claimed, vec![1, 2], "the carried row numbers must be the items' own");
}

fn system_values(result_set: &ResultSet, column: SystemColumn) -> Vec<Value> {
	match result_set.layout.position(column.name()) {
		Some(_) => row_values(&result_set.layout, &result_set.rows, column.name()),
		None => Vec::new(),
	}
}

fn row_numbers(result_set: &ResultSet) -> Vec<RowNumber> {
	system_values(result_set, SystemColumn::RowNumbers)
		.into_iter()
		.map(|value| match value {
			Value::Uint64(rownum) => RowNumber(rownum),
			other => panic!("a row number must be a uint64, got {other:?}"),
		})
		.collect()
}

#[test]
fn a_map_that_projects_a_system_column_sends_it_once() {
	// The map's own `time` column is the projection; forwarding #time beside it sends the same value twice.
	let t = stamped();
	let result_sets = t.query("FROM test::s | map { #time, id }");
	let result_set = only_result_set(&result_sets);
	assert!(
		result_set.layout.position("time").is_some(),
		"the map must output its own `time` column:\n{result_set}"
	);
	assert!(
		system_values(result_set, SystemColumn::Time).is_empty(),
		"the map already outputs the time, so #time must not ride along:\n{result_set}"
	);
	assert_eq!(ids(result_set), vec![2, 1], "the map must keep the scan's rows");
}

#[test]
fn a_map_that_renames_a_system_column_sends_only_the_new_name() {
	// A reference inside a map is consumed by the projection, so an alias must not leave #time behind.
	let t = stamped();
	let result_sets = t.query("FROM test::s | map { at: #time, id }");
	let result_set = only_result_set(&result_sets);
	assert!(result_set.layout.position("at").is_some(), "the map must output its alias:\n{result_set}");
	assert!(
		system_values(result_set, SystemColumn::Time).is_empty(),
		"the alias consumed #time, so it must not ride along:\n{result_set}"
	);
}

#[test]
fn a_system_column_used_below_a_map_stops_at_the_map() {
	// The map decides the output; a sort below it must not push #time past a map that does not list it.
	let t = stamped();
	let result_sets = t.query("FROM test::s | sort { #time } | map { id }");
	let result_set = only_result_set(&result_sets);
	assert!(
		system_values(result_set, SystemColumn::Time).is_empty(),
		"the map lists only id, so #time must stop there:\n{result_set}"
	);
	assert_eq!(row_numbers(result_set).len(), 2, "#rownum is always sent, map or not");
}

#[test]
fn a_map_that_projects_rownum_still_sends_rownum() {
	// #rownum is always sent; consuming it in a map must never drop the row address.
	let t = stamped();
	let result_sets = t.query("FROM test::s | map { #rownum, id }");
	let result_set = only_result_set(&result_sets);
	assert_eq!(
		row_numbers(result_set),
		&[RowNumber(2), RowNumber(1)],
		"#rownum must survive a map that projects it:\n{result_set}"
	);
}

#[test]
fn a_system_column_named_without_a_map_is_still_sent() {
	// Without a map the query's output is the scan's, so a sort that names #time keeps sending it.
	let t = stamped();
	let result_sets = t.query("FROM test::s | sort { #time }");
	let result_set = only_result_set(&result_sets);
	assert_eq!(
		system_values(result_set, SystemColumn::Time).len(),
		2,
		"a named #time with no map must reach the client:\n{result_set}"
	);
}

#[test]
fn a_patch_that_reads_a_system_column_does_not_send_it() {
	// A patch assignment consumes the reference like a map does, so #time must not ride along beside it.
	let t = stamped();
	let result_sets = t.query("FROM test::s | patch { at: #time }");
	let result_set = only_result_set(&result_sets);
	assert!(result_set.layout.position("at").is_some(), "the patch must add its column:\n{result_set}");
	assert!(
		system_values(result_set, SystemColumn::Time).is_empty(),
		"the patch consumed #time, so it must not ride along:\n{result_set}"
	);
}

#[test]
fn an_extend_that_reads_a_system_column_does_not_send_it() {
	// An extend expression consumes the reference like a map does, so #time must not ride along beside it.
	let t = stamped();
	let result_sets = t.query("FROM test::s | extend { at: #time }");
	let result_set = only_result_set(&result_sets);
	assert!(result_set.layout.position("at").is_some(), "the extend must add its column:\n{result_set}");
	assert!(
		system_values(result_set, SystemColumn::Time).is_empty(),
		"the extend consumed #time, so it must not ride along:\n{result_set}"
	);
}
