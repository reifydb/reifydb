// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{
	env::temp_dir,
	fs,
	sync::{Arc, Mutex},
	thread::sleep,
};

use reifydb::{
	Database, DurableAcknowledge, DurableConsumeOptions, DurableMark, DurableRecord, Params, SqliteConfig, Value,
	WithSubsystem, embedded,
};
use reifydb_examples::{command, log_query, uint64_column};
use reifydb_value::value::{duration::Duration, queue::claim_count::ClaimCount};
use tracing::info;
use tracing_subscriber::{EnvFilter, fmt};

const WAIT_STEPS: usize = 200;

fn main() {
	fmt().with_env_filter(EnvFilter::from_default_env()).init();

	let path = temp_dir().join("reifydb-example-durable-subscription");
	if path.exists() {
		fs::remove_dir_all(&path).unwrap();
	}
	let config = SqliteConfig::new(&path);

	let mut db = open(config.clone());
	info!("A durable subscription is created once and remembers what was not processed yet...");
	for rql in [
		"CREATE NAMESPACE shop",
		"CREATE TABLE shop::orders { id: int32, total: int32 } WITH { time: processing }",
		r#"
		CREATE DURABLE SUBSCRIPTION shop::new_orders { id: int32, total: int32 } WITH {
			queue: { retry: { attempts: 5, backoff: 100ms } }
		} AS {
			FROM shop::orders
		}
		"#,
	] {
		log_query(rql);
		db.admin_as_root(rql, Params::None).unwrap();
	}

	info!("The application consumes it with a callback, on a thread of the database...");
	let first = Arc::new(Mutex::new(Vec::new()));
	consume(&db, first.clone());

	command(&db, "INSERT shop::orders [{ id: 1, total: 40 }, { id: 2, total: 99 }]");
	wait_until_done(&db, 2);
	info!("Order 2 was released on its first attempt, so it came back...");
	assert_eq!(*first.lock().unwrap(), [(1, 1), (2, 1), (2, 2)]);

	info!("The application restarts, and an order arrives before anything consumes again...");
	db.stop().unwrap();
	drop(db);
	let mut db = open(config);
	command(&db, "INSERT shop::orders [{ id: 3, total: 15 }]");

	info!("The new consumer gets order 3, and the accepted orders 1 and 2 never come back...");
	let second = Arc::new(Mutex::new(Vec::new()));
	consume(&db, second.clone());
	wait_until_done(&db, 3);
	assert_eq!(*second.lock().unwrap(), [(3, 1)]);

	db.stop().unwrap();
	drop(db);
	fs::remove_dir_all(&path).unwrap();
}

fn open(config: SqliteConfig) -> Database {
	embedded::sqlite(config).with_flow(|flow| flow).build().unwrap()
}

fn consume(db: &Database, processed: Arc<Mutex<Vec<(i32, u32)>>>) {
	let options = DurableConsumeOptions {
		batch: Some(ClaimCount::new(10)),
		acknowledge: DurableAcknowledge::PerRecord,
		..DurableConsumeOptions::default()
	};
	db.durable_consume_as_root("shop::new_orders", "billing", options, move |record| {
		let (order, attempt) = order_and_attempt(record);
		processed.lock().unwrap().push((order, attempt));
		match bill(order, attempt) {
			Ok(()) => {
				info!("order {order} billed on attempt {attempt}");
				DurableMark::Accept
			}
			Err(reason) => {
				info!("order {order} failed on attempt {attempt}: {reason}");
				DurableMark::Release
			}
		}
	})
	.unwrap();
}

fn bill(order: i32, attempt: u32) -> Result<(), &'static str> {
	if order == 2 && attempt == 1 {
		return Err("the payment provider is down");
	}
	Ok(())
}

fn order_and_attempt(record: &DurableRecord) -> (i32, u32) {
	match (record.value("id"), record.value("attempt")) {
		(Some(Value::Int32(id)), Some(Value::Uint32(attempt))) => (*id, *attempt),
		other => panic!("a record must carry an order id and its attempt, got {other:?}"),
	}
}

fn wait_until_done(db: &Database, orders: u64) {
	for _ in 0..WAIT_STEPS {
		let result_sets = db.query_as_root("FROM system::queues", Params::None).unwrap();
		if uint64_column(&result_sets, "done") == [orders] {
			return;
		}
		sleep(Duration::from_milliseconds(50).unwrap().to_std());
	}
	panic!("the consumer never finished {orders} orders");
}
