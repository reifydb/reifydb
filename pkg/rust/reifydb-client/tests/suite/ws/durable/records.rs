// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_client::{DurableRecord, Value, WireFormat};

use super::{
	FEED, LONG_LEASE, accept_all, await_counters, change, connect, feed_ddl, next, only, options, run,
	source_rownum,
};

const ENVELOPE: [&str; 3] = ["token", "item", "deadline"];

fn payload(record: &DurableRecord) -> Vec<(String, Value)> {
	// Token, item and deadline belong to one claim; every other column must be equal across formats.
	record.values.iter().filter(|(name, _)| !ENVELOPE.contains(&name.as_str())).cloned().collect()
}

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
fn rbcf_delivers_the_same_records_as_the_default_format() {
	// The binary path has its own envelope and routing, so it must deliver exactly the text path's records.
	run(|ctx| async move {
		ctx.root.admin(&feed_ddl("binary"), None).await.unwrap();
		ctx.root.command("insert app::t [{ id: 1, v: 10 }, { id: 2, v: 20 }]", None).await.unwrap();
		await_counters(&ctx.root, "feed", |counters| counters.depth == 2).await;
		await_counters(&ctx.root, "binary", |counters| counters.depth == 2).await;

		let text_client = connect(ctx.port, WireFormat::Results).await;
		let binary_client = connect(ctx.port, WireFormat::Rbcf).await;
		let mut text = text_client.durable_consume(FEED, "w1", options(10, LONG_LEASE)).await.unwrap();
		let mut binary =
			binary_client.durable_consume("app::binary", "w1", options(10, LONG_LEASE)).await.unwrap();

		let from_text = next(&mut text).await;
		let from_binary = next(&mut binary).await;

		assert_eq!(from_text.content_type, "application/vnd.reifydb.results");
		assert_eq!(from_binary.content_type, "application/vnd.reifydb.rbcf");
		assert_eq!(from_text.len(), 2);
		let text_payload: Vec<_> = from_text.iter().map(payload).collect();
		let binary_payload: Vec<_> = from_binary.iter().map(payload).collect();
		assert_eq!(binary_payload, text_payload);
		let names =
			|record: &DurableRecord| record.values.iter().map(|(name, _)| name.clone()).collect::<Vec<_>>();
		assert_eq!(
			names(from_binary.iter().next().unwrap()),
			["token", "item", "attempt", "deadline", "id", "v", "change", "source_rownum"]
		);
		assert_eq!(names(from_binary.iter().next().unwrap()), names(from_text.iter().next().unwrap()));

		// An update waits behind its row's insert, so it must be read from the batch after.
		ctx.root.command("update app::t { v: 21 } filter { id == 2 }", None).await.unwrap();
		accept_all(&text_client, &from_text).await;
		accept_all(&binary_client, &from_binary).await;
		let update_from_text = next(&mut text).await;
		let update_from_binary = next(&mut binary).await;
		assert_eq!(change(only(&update_from_binary)), "update");
		assert_eq!(payload(only(&update_from_binary)), payload(only(&update_from_text)));

		accept_all(&binary_client, &update_from_binary).await;
		assert_eq!(await_counters(&ctx.root, "binary", |counters| counters.done == 3).await.in_flight, 0);
	});
}
