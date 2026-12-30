// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::{params::Params, value::Value};

const ROWS: &str = "[{ id: 1, pool: 'a' }, { id: 2, pool: 'b' }, { id: 3, pool: 'a' }, { id: 4, pool: 'c' }]";

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::pools FOR utf8 AS uint32");
	t.admin(
		"CREATE TABLE test::t { id: int32, pool: utf8 with { dictionary: test::pools } } WITH { partition: { by: { dictionary::id(pool) } } }",
	);
	t.admin(
		"CREATE TRANSACTIONAL VIEW test::v { id: int32, pool: utf8 with { dictionary: test::pools } } WITH { partition: { by: { dictionary::id(pool) } } } AS { FROM test::t }",
	);
	t.admin(
		"CREATE RINGBUFFER test::rb { id: int32, pool: utf8 with { dictionary: test::pools } } WITH { capacity: 10, partition: { by: { dictionary::id(pool) } } }",
	);
	t.admin(
		"CREATE RINGBUFFER test::plain { id: int32, pool: utf8 } WITH { capacity: 10, partition: { by: { pool } } }",
	);
	for source in ["test::t", "test::rb", "test::plain"] {
		t.command(&format!("INSERT {source} {ROWS}"));
	}
	t
}

#[test]
fn a_dictionary_partition_key_answers_exactly_what_the_plain_filter_answers() {
	// The wrapped filter never prunes, so any difference means the id lookup pruned to the wrong partition,
	// or a miss returned a different shape than a scan that found nothing.
	let t = engine();
	let keys = [
		Value::Utf8("a".to_string()),
		Value::Utf8("b".to_string()),
		Value::Utf8("never".to_string()),
		Value::Int32(3),
		Value::none(),
	];
	for source in ["test::t", "test::v", "test::rb", "test::plain"] {
		for key in &keys {
			let pruned = run(
				&t,
				&format!(
					"FROM {source} | filter {{ pool == $1 }} | sort {{ id: ASC }} | map {{ v: id }}"
				),
				ordinal(vec![key.clone()]),
			);
			let plain = run(
				&t,
				&format!(
					"FROM {source} | filter {{ (pool == $1) == true }} | sort {{ id: ASC }} | map {{ v: id }}"
				),
				ordinal(vec![key.clone()]),
			);
			assert_eq!(pruned, plain, "{source} with {key:?}");
		}
	}
}

#[test]
fn a_dictionary_partition_key_answers_the_rows_of_its_partition() {
	// A pruned scan must read every row stored under the value's id; hashing the text would read none.
	let t = engine();
	for source in ["test::t", "test::v", "test::rb", "test::plain"] {
		let by_key = format!("FROM {source} | filter {{ pool == $1 }} | sort {{ id: ASC }} | map {{ v: id }}");
		assert_eq!(run(&t, &by_key, ordinal(vec![Value::Utf8("a".to_string())])), ids(&["1", "3"]), "{source}");
		assert_eq!(run(&t, &by_key, ordinal(vec![Value::Utf8("never".to_string())])), ids(&[]), "{source}");

		let constant =
			format!("FROM {source} | filter {{ pool == 'b' }} | sort {{ id: ASC }} | map {{ v: id }}");
		assert_eq!(run(&t, &constant, Params::None), ids(&["2"]), "{source}");

		let listed = format!(
			"FROM {source} | filter {{ pool in ['a', 'never', 'c'] }} | sort {{ id: ASC }} | map {{ v: id }}"
		);
		assert_eq!(run(&t, &listed, Params::None), ids(&["1", "3", "4"]), "{source}");

		let none_listed = format!(
			"FROM {source} | filter {{ pool in ['never'] }} | sort {{ id: ASC }} | map {{ v: id }}"
		);
		assert_eq!(run(&t, &none_listed, Params::None), ids(&[]), "{source}");
	}
}

#[test]
fn a_partition_key_on_a_ringbuffer_plans_the_run_time_partition_scan() {
	// Without the run-time node every scan reads every partition and still answers the right rows, so only
	// the plan shows the pruning is gone.
	let t = engine();
	for (source, name) in [("test::rb", "rb"), ("test::plain", "plain")] {
		let plan = explain(&t, &format!("from {source} filter {{pool == $1}}"));
		assert_eq!(
			plan.iter().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(),
			["Filter", "PartitionParameterScan", "RingBufferScan"],
			"{source}"
		);
		let key = if name == "rb" {
			"dictionary($1)"
		} else {
			"$1"
		};
		assert_eq!(plan[1].1, format!("source={name} keys=[pool={key}]"), "{source}");
	}

	let constant = explain(&t, "from test::rb filter {pool == 'a'}");
	assert_eq!(
		constant[1],
		("PartitionParameterScan".to_string(), "source=rb keys=[pool=dictionary(a)]".to_string())
	);

	let table = explain(&t, "from test::t filter {pool == $1}");
	assert_eq!(table[1].1, "source=t keys=[pool=dictionary($1)]");
}

fn value_keyed_engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE DICTIONARY test::pools FOR utf8 AS uint32");
	let pool = "pool: utf8 with { dictionary: test::pools }";
	let by = "partition: { by: { dictionary::value(pool) } }";
	t.admin(&format!("CREATE TABLE test::t {{ id: int32, {pool} }} WITH {{ {by} }}"));
	t.admin(&format!(
		"CREATE TRANSACTIONAL VIEW test::v {{ id: int32, {pool} }} WITH {{ {by} }} AS {{ FROM test::t }}"
	));
	t.admin(&format!("CREATE RINGBUFFER test::rb {{ id: int32, {pool} }} WITH {{ capacity: 10, {by} }}"));
	t.admin("CREATE TABLE test::plain { id: int32, pool: utf8 } WITH { partition: { by: { pool } } }");
	t.admin(
		"CREATE RINGBUFFER test::plain_rb { id: int32, pool: utf8 } WITH { capacity: 10, partition: { by: { pool } } }",
	);
	for source in ["test::t", "test::rb", "test::plain", "test::plain_rb"] {
		t.command(&format!("INSERT {source} {ROWS}"));
	}
	t
}

#[test]
fn a_value_keyed_partition_filter_plans_exactly_as_the_same_filter_on_a_plain_text_column() {
	// A marked column must prune by the text with no dictionary step, otherwise the plan still needs a lookup.
	let t = value_keyed_engine();
	for (marked, plain) in [("t", "plain"), ("rb", "plain_rb")] {
		for filter in
			["pool == $1", "pool == 'a'", "pool in ['a', 'never']", "pool in $1", "pool == 'a' and id == 1"]
		{
			let renamed: Vec<(String, String)> =
				explain(&t, &format!("from test::{plain} filter {{{filter}}}"))
					.into_iter()
					.map(|(kind, detail)| {
						let detail = detail.replace(
							&format!("source={plain} "),
							&format!("source={marked} "),
						);
						(
							kind,
							detail.replace(
								&format!("test::{plain}"),
								&format!("test::{marked}"),
							),
						)
					})
					.collect();

			let plan = explain(&t, &format!("from test::{marked} filter {{{filter}}}"));

			assert_eq!(plan, renamed, "{marked}: {filter}");
			assert!(
				plan.iter().all(|(_, detail)| !detail.contains("dictionary(")),
				"{marked}: {filter}: {plan:?}"
			);
		}
	}
	let pruned = explain(&t, "from test::rb filter {pool == $1}");
	assert_eq!(pruned[1], ("PartitionParameterScan".to_string(), "source=rb keys=[pool=$1]".to_string()));
}

#[test]
fn a_value_keyed_partition_key_answers_exactly_what_the_plain_filter_answers() {
	// The wrapped filter never prunes, so any difference means the text key pruned to the wrong partition.
	let t = value_keyed_engine();
	let keys = [
		Value::Utf8("a".to_string()),
		Value::Utf8("b".to_string()),
		Value::Utf8("never".to_string()),
		Value::Int32(3),
		Value::none(),
	];
	for source in ["test::t", "test::v", "test::rb"] {
		for key in &keys {
			let pruned = run(
				&t,
				&format!(
					"FROM {source} | filter {{ pool == $1 }} | sort {{ id: ASC }} | map {{ v: id }}"
				),
				ordinal(vec![key.clone()]),
			);
			let plain = run(
				&t,
				&format!(
					"FROM {source} | filter {{ (pool == $1) == true }} | sort {{ id: ASC }} | map {{ v: id }}"
				),
				ordinal(vec![key.clone()]),
			);
			assert_eq!(pruned, plain, "{source} with {key:?}");
		}
		let listed = format!(
			"FROM {source} | filter {{ pool in ['a', 'never', 'c'] }} | sort {{ id: ASC }} | map {{ v: id }}"
		);
		assert_eq!(run(&t, &listed, Params::None), ids(&["1", "3", "4"]), "{source}");
		let absent = format!("FROM {source} | filter {{ pool == 'never' }} | map {{ v: id }}");
		assert_eq!(run(&t, &absent, Params::None), ids(&[]), "{source}");
	}
	let entries = run(&t, "FROM test::pools | filter { value == 'never' } | map { v: id }", Params::None);
	assert_eq!(entries, ids(&[]), "a read of an absent text must never intern it");
}

fn explain(t: &TestEngine, rql: &str) -> Vec<(String, String)> {
	let result = t.inner().query_as(TestEngine::identity(), &format!("CALL rql::explain(\"{rql}\")"), Params::None);
	assert!(result.error.is_none(), "{:?}", result.error);
	let result_set = result.result_sets.last().expect("a result set");
	let (_, _, kind) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == "kind")
		.expect("column kind");
	let (_, _, detail) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == "detail")
		.expect("column detail");
	(0..kind.len()).map(|i| (kind[i].to_string(), detail[i].to_string())).collect()
}

#[derive(Debug, PartialEq)]
enum Answer {
	Rows(Vec<String>),
	Error(String, String),
}

fn ordinal(values: Vec<Value>) -> Params {
	Params::Ordinal(Arc::new(values))
}

fn ids(values: &[&str]) -> Answer {
	Answer::Rows(values.iter().map(|v| v.to_string()).collect())
}

fn run(t: &TestEngine, rql: &str, params: Params) -> Answer {
	let result = t.inner().query_as(TestEngine::identity(), rql, params);
	if let Some(err) = result.error {
		let diagnostic = err.diagnostic();
		return Answer::Error(diagnostic.code.clone(), diagnostic.message.clone());
	}
	let result_set = result.result_sets.last().expect("a result set");
	let (_, _, values) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == "v")
		.expect("column v");
	Answer::Rows(values.iter().map(|value| value.to_string()).collect())
}
