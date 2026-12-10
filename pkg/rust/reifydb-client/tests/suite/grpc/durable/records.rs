// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::Value;

use super::{FEED, LONG_LEASE, accept_all, await_counters, change, next, only, options, run, source_rownum};

#[test]
fn insert_update_remove_of_one_row_arrive_in_order_with_the_same_source_rownum() {
	// Without the same source row number in order, a consumer ties an update to the wrong row.
	run(|ctx| async move {
		ctx.root.command("insert app::t [{ id: 1, v: 10 }]", None).await.unwrap();
		ctx.root.command("update app::t { v: 20 } filter { id == 1 }", None).await.unwrap();
		ctx.root.command("delete app::t filter { id == 1 }", None).await.unwrap();
		await_counters(&ctx.root, "feed", |counters| counters.depth == 3).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(1, LONG_LEASE)).await.unwrap();

		let mut seen = Vec::new();
		for _ in 0..3 {
			let batch = next(&mut consumer).await;
			let record = only(&batch);
			seen.push((change(record).to_string(), record.value("v").cloned(), source_rownum(record)));
			accept_all(&ctx.root, &batch).await;
		}

		let rownum = seen[0].2;
		assert_eq!(
			seen,
			[
				("insert".to_string(), Some(Value::Int32(10)), rownum),
				("update".to_string(), Some(Value::Int32(20)), rownum),
				("remove".to_string(), Some(Value::Int32(20)), rownum),
			]
		);
	});
}

#[test]
fn records_arrive_as_rbcf_with_the_claim_columns_around_the_user_columns() {
	// The record shape is the contract with ws: a missing or reordered column breaks shared consumers.
	run(|ctx| async move {
		ctx.root.command("insert app::t [{ id: 1, v: 10 }, { id: 2, v: 20 }]", None).await.unwrap();
		await_counters(&ctx.root, "feed", |counters| counters.depth == 2).await;
		let mut consumer = ctx.root.durable_consume(FEED, "w1", options(10, LONG_LEASE)).await.unwrap();

		let batch = next(&mut consumer).await;

		assert_eq!(batch.content_type, "application/vnd.reifydb.rbcf");
		assert_eq!(batch.len(), 2);
		for (record, (id, v)) in batch.iter().zip([(1, 10), (2, 20)]) {
			let names: Vec<&str> = record.values.iter().map(|(name, _)| name.as_str()).collect();
			assert_eq!(
				names,
				["token", "item", "attempt", "deadline", "id", "v", "change", "source_rownum"]
			);
			assert_eq!(record.value("id"), Some(&Value::Int32(id)));
			assert_eq!(record.value("v"), Some(&Value::Int32(v)));
			assert_eq!(change(record), "insert");
		}
	});
}
