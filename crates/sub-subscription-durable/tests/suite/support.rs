// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc, Mutex,
		atomic::{AtomicBool, Ordering},
	},
	thread::sleep,
};

use reifydb::{ConfigKey, WithSubsystem, testing::db::TestDb};
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_sub_subscription_durable::consumer::{
	DurableSubscriptionConsumers,
	request::{Acknowledgement, ConsumeOptions, ConsumeRequest, Consuming},
};
use reifydb_subscription::delivery::{DurableConsumerId, DurableDelivery, DurableSubscriptionDelivery};
use reifydb_test_harness::fixture::identity::identity;
use reifydb_value::{
	error::Diagnostic,
	value::{
		Value, datetime::DateTime, duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount,
		uuid::Uuid7,
	},
};
use tokio::runtime::{Builder, Runtime};

pub const TIMEOUT: Duration = Duration::from_seconds_const(10);
pub const LONG_LEASE: Duration = Duration::from_seconds_const(60);
pub const SHORT_LEASE: Duration = Duration::from_milliseconds_const(300);
pub const FEED: &str = "app::feed";

#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
	pub consumer: DurableConsumerId,
	pub columns: Vec<String>,
	pub tokens: Vec<String>,
	pub items: Vec<u64>,
	pub attempts: Vec<u32>,
	pub deadlines: Vec<DateTime>,
	pub ids: Vec<i32>,
}

#[derive(Default)]
pub struct FakeDelivery {
	records: Mutex<Vec<Batch>>,
	closed: Mutex<Vec<(DurableConsumerId, Option<Diagnostic>)>>,
	pub disconnected: AtomicBool,
	pub fail_encode: AtomicBool,
}

impl DurableSubscriptionDelivery for FakeDelivery {
	fn deliver_records(
		&self,
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DurableDelivery {
		if self.fail_encode.load(Ordering::SeqCst) {
			return DurableDelivery::EncodeFailed {
				message: "the fake cannot encode".to_string(),
			};
		}
		if self.disconnected.load(Ordering::SeqCst) {
			return DurableDelivery::Disconnected;
		}
		self.records.lock().unwrap().push(batch_of(consumer, &layout, &rows));
		DurableDelivery::Delivered
	}

	fn deliver_closed(&self, consumer: DurableConsumerId, reason: Option<Diagnostic>) -> DurableDelivery {
		self.closed.lock().unwrap().push((consumer, reason));
		DurableDelivery::Delivered
	}
}

impl FakeDelivery {
	pub fn batches(&self) -> Vec<Batch> {
		self.records.lock().unwrap().clone()
	}

	pub fn closes(&self) -> Vec<(DurableConsumerId, Option<Diagnostic>)> {
		self.closed.lock().unwrap().clone()
	}

	pub fn await_batches(&self, db: &TestDb, count: usize, timeout: Duration) -> Vec<Batch> {
		// A delivery arrives from the loop task, so the test thread has to wait for it rather than read once.
		db.poll_until(
			|| {
				let batches = self.batches();
				(batches.len() >= count).then_some(batches)
			},
			timeout,
		)
		.unwrap_or_else(|| panic!("expected {count} record batches within {timeout}, got {:?}", self.batches()))
	}

	pub fn await_closed(&self, db: &TestDb, timeout: Duration) -> Diagnostic {
		// Every close the server pushes carries a reason; a close without one would leave the client guessing.
		let (_, reason) = db
			.poll_until(|| self.closes().into_iter().next(), timeout)
			.unwrap_or_else(|| panic!("expected a close within {timeout}, got none"));
		reason.expect("a pushed close must carry its reason")
	}
}

fn batch_of(consumer: DurableConsumerId, layout: &RowLayout, rows: &[Row]) -> Batch {
	// Every cell is matched on its type below, so a wrong column type must fail here and never pass silently.
	let column = |name: &str| -> Vec<Value> {
		let column = layout
			.columns()
			.iter()
			.find(|column| column.name == name)
			.unwrap_or_else(|| panic!("delivered records must carry `{name}`"));
		rows.iter().map(|row| row.value(column.slot)).collect()
	};

	Batch {
		consumer,
		columns: layout.columns().iter().map(|column| column.name.clone()).collect(),
		tokens: column("token")
			.into_iter()
			.map(|value| match value {
				Value::Utf8(token) => token,
				other => panic!("token must be utf8, got {other:?}"),
			})
			.collect(),
		items: column("item")
			.into_iter()
			.map(|value| match value {
				Value::Uint64(item) => item,
				other => panic!("item must be uint64, got {other:?}"),
			})
			.collect(),
		attempts: column("attempt")
			.into_iter()
			.map(|value| match value {
				Value::Uint32(attempt) => attempt,
				other => panic!("attempt must be uint32, got {other:?}"),
			})
			.collect(),
		deadlines: column("deadline")
			.into_iter()
			.map(|value| match value {
				Value::DateTime(deadline) => deadline,
				other => panic!("deadline must be a datetime, got {other:?}"),
			})
			.collect(),
		ids: column("id")
			.into_iter()
			.map(|value| match value {
				Value::Int32(id) => id,
				other => panic!("id must be int32, got {other:?}"),
			})
			.collect(),
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counters {
	pub depth: u64,
	pub in_flight: u64,
	pub dead: u64,
	pub done: u64,
}

pub struct Harness {
	pub consumers: DurableSubscriptionConsumers,
	pub runtime: Runtime,
	pub db: TestDb,
}

pub fn harness() -> Harness {
	harness_with(Duration::from_milliseconds_const(50), "100ms")
}

pub fn harness_with(lease_timeout_interval: Duration, backoff: &str) -> Harness {
	// The lease timeout interval is read once at boot, so it has to be set before the database is built;
	// items only reach the queue of a subscription through its flow, so the flow subsystem is required.
	let db = TestDb::builder().running_clock().lifecycle_auto().memory(|builder| {
		builder.with_config(ConfigKey::QueueLeaseTimeoutInterval, Value::Duration(lease_timeout_interval))
			.with_flow(|flow| flow)
	});
	db.admin("create namespace app");
	db.admin("create table app::t { id: int32 } with { time: processing }");
	db.admin(&feed_ddl("feed", backoff));

	let consumers = db
		.engine()
		.ioc()
		.resolve::<DurableSubscriptionConsumers>()
		.expect("the durable subscription subsystem registers its consumers");
	let runtime = Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("test runtime");

	Harness {
		consumers,
		runtime,
		db,
	}
}

pub fn feed_ddl(name: &str, backoff: &str) -> String {
	format!(
		"create durable subscription app::{name} {{ id: int32 }} with {{ queue: {{ retry: {{ attempts: 3, backoff: {backoff} }} }} }} as {{ from app::t map {{ id }} }}"
	)
}

impl Harness {
	pub fn connection(&self) -> Uuid7 {
		Uuid7::generate(self.db.engine().clock(), self.db.engine().rng())
	}

	pub fn alice(&self) -> IdentityId {
		// A fresh identity holds no role, so only a connect policy can admit it.
		identity("alice").create(&self.db).id
	}

	pub fn insert(&self, ids: &[i32]) {
		// The flow is asynchronous; without the wait a test would race the items it just wrote.
		let rows: Vec<String> = ids.iter().map(|id| format!("{{ id: {id} }}")).collect();
		self.db.command(&format!("insert app::t [{}]", rows.join(", ")));
		assert!(self.db.await_all_flows(TIMEOUT), "the subscription flow must catch up");
	}

	pub fn try_consume(
		&self,
		connection: Uuid7,
		identity: IdentityId,
		subscription: &str,
		worker: &str,
		options: ConsumeOptions,
		delivery: Arc<FakeDelivery>,
	) -> Result<Consuming, Diagnostic> {
		self.runtime
			.block_on(self.consumers.consume(
				connection,
				identity,
				ConsumeRequest {
					subscription: subscription.to_string(),
					worker: worker.to_string(),
					options,
				},
				delivery,
			))
			.expect("consume must not fail unexpectedly")
	}

	pub fn consume(
		&self,
		connection: Uuid7,
		subscription: &str,
		batch: u32,
		lease_ttl: Duration,
	) -> (DurableConsumerId, Arc<FakeDelivery>) {
		let delivery = Arc::new(FakeDelivery::default());
		let consuming = self
			.try_consume(
				connection,
				IdentityId::root(),
				subscription,
				"w1",
				options(batch, lease_ttl),
				delivery.clone(),
			)
			.unwrap_or_else(|refusal| panic!("consume must succeed: {} {}", refusal.code, refusal.message));
		(consuming.consumer, delivery)
	}

	pub fn acknowledge(
		&self,
		connection: Uuid7,
		consumer: DurableConsumerId,
		ack: Acknowledgement,
	) -> Result<Vec<String>, Diagnostic> {
		self.runtime
			.block_on(self.consumers.acknowledge(connection, consumer, ack))
			.expect("acknowledge must not fail unexpectedly")
	}

	pub fn accept(&self, connection: Uuid7, consumer: DurableConsumerId, tokens: &[String]) -> Vec<String> {
		self.acknowledge(
			connection,
			consumer,
			Acknowledgement {
				accept: tokens.to_vec(),
				..Acknowledgement::default()
			},
		)
		.unwrap_or_else(|refusal| panic!("accept must succeed: {} {}", refusal.code, refusal.message))
	}

	pub fn extend(
		&self,
		connection: Uuid7,
		consumer: DurableConsumerId,
		tokens: &[String],
		by: Duration,
	) -> Result<Vec<String>, Diagnostic> {
		self.runtime
			.block_on(self.consumers.extend(connection, consumer, tokens.to_vec(), by))
			.expect("extend must not fail unexpectedly")
	}

	pub fn counters(&self, subscription: &str) -> Counters {
		// Reads the queue of the subscription through the system table an operator would use.
		let id = self.subscription_id(subscription);
		let frames = self.db.query(&format!("from system::queues filter {{ name == 'ds_{id}' }}"));
		let value = |name: &str| match frames[0].column(name).unwrap().next().unwrap() {
			Value::Uint64(count) => count,
			other => panic!("{name} must be uint64, got {other:?}"),
		};
		Counters {
			depth: value("depth"),
			in_flight: value("in_flight"),
			dead: value("dead"),
			done: value("done"),
		}
	}

	pub fn await_counters(&self, subscription: &str, want: impl Fn(&Counters) -> bool) -> Counters {
		// Counters move in the post-commit step, so a read right after a reply may still see the old values.
		self.db.poll_until(
			|| {
				let counters = self.counters(subscription);
				want(&counters).then_some(counters)
			},
			TIMEOUT,
		)
		.unwrap_or_else(|| panic!("counters never matched, last {:?}", self.counters(subscription)))
	}

	pub fn subscription_id(&self, name: &str) -> u64 {
		let frames =
			self.db.query(&format!("from system::subscription::durable filter {{ name == '{name}' }}"));
		match frames[0].column("id").unwrap().next().unwrap() {
			Value::Uint64(id) => id,
			other => panic!("id must be uint64, got {other:?}"),
		}
	}

	pub fn live_consumers(&self) -> usize {
		self.consumers.consumer_stats().len()
	}
}

pub fn options(batch: u32, lease_ttl: Duration) -> ConsumeOptions {
	ConsumeOptions {
		batch: Some(ClaimCount::new(batch)),
		lease_ttl: Some(lease_ttl),
	}
}

pub fn settle_for(duration: Duration) {
	// Used only to prove that something does NOT happen within a window.
	sleep(duration.to_std());
}

pub fn await_task_end(db: &TestDb, delivery: &Arc<FakeDelivery>) {
	// The loop task owns the consumer state, which owns the delivery; one owner left means the task is gone.
	db.poll_until(|| (Arc::strong_count(delivery) == 1).then_some(()), TIMEOUT)
		.unwrap_or_else(|| panic!("the consumer task must end, {} owners left", Arc::strong_count(delivery)));
}
