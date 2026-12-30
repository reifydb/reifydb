// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{
	Arc,
	atomic::{AtomicBool, Ordering},
};

use reifydb_codec::result_set::ResultSet;
use reifydb_model::{
	interface::catalog::object::ObjectId, key::partition::PartitionKey, partition::partition_of_exact_values,
};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::{
	interceptor::{interceptors::Interceptors, series_row::series_row_pre_insert},
	transaction::Transaction,
};
use reifydb_value::{
	params,
	value::{Value, identity::IdentityId, partition::Partition},
};

fn collect_n(result_sets: &[ResultSet]) -> Vec<i32> {
	let mut out: Vec<i32> =
		result_sets.iter().flat_map(|f| f.rows().map(|r| r.get::<i32>("n").unwrap().unwrap())).collect();
	out.sort();
	out
}

#[test]
fn bulk_inserted_partitioned_series_rows_are_reachable_through_the_partitioned_read_path() {
	// The bulk path had no partitioned branch and wrote every row under an unpartitioned series
	// key, while every reader of a partitioned series scans the partitioned keyspace. The rows
	// were durable and unreachable at the same time, which reads as silent data loss.
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE SERIES test::s { ts: int64, region: utf8, n: int32 } WITH { key: ts, partition: { by: { region } } }",
	);

	let mut builder = t.bulk_insert(identity);
	builder.series("test::s")
		.row(params! { ts: 10, region: "us", n: 1 })
		.row(params! { ts: 20, region: "eu", n: 2 })
		.row(params! { ts: 30, region: "us", n: 3 })
		.done();
	let result = builder.execute().unwrap();

	assert_eq!(result.series[0].inserted, 3);
	assert_eq!(collect_n(&t.query("FROM test::s")), vec![1, 2, 3], "an object-wide scan must see every row");
	assert_eq!(
		collect_n(&t.query("FROM test::s FILTER region == \"us\"")),
		vec![1, 3],
		"a pruned partition scan must find the rows the bulk path wrote into that partition"
	);
	assert_eq!(collect_n(&t.query("FROM test::s FILTER region == \"eu\"")), vec![2]);
}

#[test]
fn bulk_inserted_partitioned_series_rows_answer_a_pushed_key_span() {
	// The pruned scan bounds the key span inside the partition prefix, so a row written under the
	// wrong prefix or with a mis-sequenced key falls outside the window rather than failing loudly.
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE SERIES test::s { ts: int64, region: utf8, n: int32 } WITH { key: ts, partition: { by: { region } } }",
	);

	let mut builder = t.bulk_insert(identity);
	builder.series("test::s")
		.row(params! { ts: 10, region: "us", n: 1 })
		.row(params! { ts: 20, region: "us", n: 2 })
		.row(params! { ts: 30, region: "us", n: 3 })
		.row(params! { ts: 20, region: "eu", n: 4 })
		.done();
	builder.execute().unwrap();

	assert_eq!(
		collect_n(&t.query("FROM test::s FILTER region == \"us\" and ts >= 20")),
		vec![2, 3],
		"the pushed span must keep exactly the in-range rows of the pruned partition"
	);
	assert_eq!(
		collect_n(&t.query("FROM test::s FILTER region == \"us\" and ts >= 20 and ts <= 20")),
		vec![2],
		"a single-key span must not pick up the other partition's row at the same key"
	);
}

#[test]
fn bulk_inserted_unpartitioned_series_rows_stay_reachable() {
	// The partitioned branch is selected off the series definition, so a series without partition
	// columns must keep taking the plain series key.
	let t = TestEngine::new();
	let identity = TestEngine::identity();

	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE SERIES test::s { ts: int64, n: int32 } WITH { key: ts }");

	let mut builder = t.bulk_insert(identity);
	builder.series("test::s").row(params! { ts: 10, n: 1 }).row(params! { ts: 20, n: 2 }).done();
	builder.execute().unwrap();

	assert_eq!(collect_n(&t.query("FROM test::s")), vec![1, 2]);
	assert_eq!(collect_n(&t.query("FROM test::s FILTER ts >= 20")), vec![2]);
}

fn region(name: &str) -> Partition {
	partition_of_exact_values(&[Value::Utf8(name.to_string())]).unwrap()
}

fn region_registered(t: &TestEngine, name: &str) -> bool {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let series = catalog.find_series_by_name(&mut txn, namespace.id(), "s").unwrap().unwrap();
	let key = PartitionKey::new(ObjectId::Series(series.id), region(name));
	txn.get(&[key.into()]).unwrap().pop().flatten().is_some()
}

#[test]
fn a_bulk_insert_registers_its_partition_even_when_the_registry_row_is_removed_while_it_runs() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin(
		"CREATE SERIES test::s { ts: int64, region: utf8, n: int32 } WITH { key: ts, partition: { by: { region } } }",
	);
	t.command("INSERT test::s [{ ts: 1, region: \"us\", n: 1 }]");
	t.command("DELETE test::s FILTER { region == \"us\" }");
	assert!(region_registered(&t, "us"), "precondition: the emptied partition is still registered");

	let engine = t.inner().clone();
	let armed = Arc::new(AtomicBool::new(false));
	let trigger = armed.clone();
	t.add_interceptor_factory(Arc::new(move |interceptors: &mut Interceptors| {
		let engine = engine.clone();
		let armed = armed.clone();
		interceptors.series_row_pre_insert.add(Arc::new(series_row_pre_insert(move |ctx| {
			if armed.swap(false, Ordering::SeqCst) {
				let mut admin = engine.begin_admin(IdentityId::system())?;
				Transaction::Admin(&mut admin).remove(vec![(
					PartitionKey::new(ObjectId::Series(ctx.series.id), region("us")).into(),
					None,
				)])?;
				admin.commit()?;
			}
			Ok(())
		})));
	}));

	trigger.store(true, Ordering::SeqCst);
	let mut builder = t.bulk_insert(TestEngine::identity());
	builder.series("test::s").row(params! { ts: 9, region: "us", n: 9 }).done();
	builder.execute().expect("the bulk commits");

	assert!(!trigger.load(Ordering::SeqCst), "precondition: the removal ran inside the bulk transaction");
	assert!(
		region_registered(&t, "us"),
		"the bulk wrote a row into the partition, so its registry row must exist or column scans skip the partition"
	);
	assert_eq!(
		collect_n(&t.query("FROM test::s FILTER region == \"us\"")),
		vec![9],
		"the bulk row must be readable"
	);
}
