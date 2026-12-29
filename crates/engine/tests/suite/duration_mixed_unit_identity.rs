// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};

fn ids(result_sets: &[ResultSet]) -> Vec<String> {
	assert_eq!(result_sets.len(), 1, "expected one result set, got {}", result_sets.len());
	let (_, _, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "id")
		.expect("column id");
	values.iter().map(|value| value.to_string()).collect()
}

fn row_count(result_sets: &[ResultSet]) -> usize {
	assert_eq!(result_sets.len(), 1, "expected one result set, got {}", result_sets.len());
	result_sets[0].row_count()
}

#[test]
fn group_by_distinct_sort_and_join_agree_that_a_month_is_not_thirty_days() {
	// Duration identity compares months, then days, then nanos; every operator must follow that one rule.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::d { id: int32, d: duration }");
	t.admin("CREATE TABLE test::k { k: duration }");
	t.command(
		"INSERT test::d [{ id: 1, d: duration::months(1) }, { id: 2, d: duration::days(30) }, { id: 3, d: duration::days(40) }]",
	);
	t.command("INSERT test::k [{ k: duration::days(30) }]");

	let groups = row_count(&t.query("FROM test::d | aggregate { n: math::count(id) } by { d }"));
	let distinct = row_count(&t.query("FROM test::d | distinct { d }"));
	let sorted = ids(&t.query("FROM test::d | sort { d: ASC }"));
	let hash_join =
		ids(&t.query("FROM test::d | inner join { from test::k } as o using (d, o.k) | sort { id: ASC }"));
	let loop_join = ids(&t.query(
		"FROM test::d | inner join { from test::k } as o using (d, o.k) or (d, o.k) | sort { id: ASC }",
	));

	assert_eq!(
		(groups, distinct, sorted, hash_join, loop_join),
		(
			3,
			3,
			vec!["2".to_string(), "3".to_string(), "1".to_string()],
			vec!["2".to_string()],
			vec!["2".to_string()]
		)
	);
}
