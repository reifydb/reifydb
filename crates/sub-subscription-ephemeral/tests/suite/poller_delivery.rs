// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb::{
	Clock, MockClock,
	codec::wire::WireFormat as ClientWireFormat,
	engine::ephemeral_subscription::EphemeralSubscriptionServiceRef,
	model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId,
	runtime::{context::rng::Rng, sync::mutex::Mutex},
	sub_core::{
		registry::EphemeralSubscriptionRegistry,
		wire_sink::{ChangeDelivery, EphemeralSubscribedEntry, WireSink, result_sets_of},
	},
	sub_subscription_ephemeral::{poller::StoreBackedPoller, store::EphemeralSubscriptionStore},
	subscription::delivery::{DeliveryResult, EphemeralSubscriptionDelivery},
	value::{
		error::Diagnostic,
		value::{
			Value,
			change_op::ChangeOp,
			duration::Duration,
			uuid::Uuid7,
			value_type::{ValueType, field::FieldType},
		},
	},
};
use reifydb_codec::{
	result_set::ResultSet,
	row::{layout::RowLayout, view::Row},
};
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_sub_subscription_ephemeral::store::store_capacity::StoreCapacity;
use reifydb_testing::db::TestDb;
use reifydb_transaction_api::staged::{StagedBatch, StagedCommit};

#[derive(Clone)]
struct RecordingSink {
	seen: Arc<Mutex<Vec<i64>>>,
}

impl RecordingSink {
	fn new() -> Self {
		Self {
			seen: Arc::new(Mutex::new(Vec::new())),
		}
	}

	fn values(&self) -> Vec<i64> {
		self.seen.lock().clone()
	}
}

impl WireSink for RecordingSink {
	type Format = ();

	fn client_wire_format(_format: Self::Format) -> ClientWireFormat {
		ClientWireFormat::Rbcf
	}

	fn send_ephemeral_subscribed(&self, _ephemeral_subscriptions: &[EphemeralSubscribedEntry]) -> DeliveryResult {
		DeliveryResult::Delivered
	}

	fn send_change(
		&self,
		_format: Self::Format,
		entries: Vec<(EphemeralSubscriptionId, Vec<StagedCommit>)>,
	) -> ChangeDelivery {
		let mut seen = self.seen.lock();
		for (id, commits) in entries {
			let result_sets = result_sets_of(id, commits);
			seen.extend(result_sets.iter().map(|result_set| first_value(result_set)));
		}
		ChangeDelivery::Delivered {
			failed: Vec::new(),
		}
	}

	fn send_ephemeral_subscription_closed(
		&self,
		_ephemeral_subscription_id: EphemeralSubscriptionId,
		_reason: Option<Diagnostic>,
	) -> DeliveryResult {
		DeliveryResult::Delivered
	}
}

fn first_value(result_set: &ResultSet) -> i64 {
	let column = result_set.layout.user_columns().next().expect("one column");
	match result_set.rows[0].value(column.slot) {
		Value::Int64(value) => value,
		other => panic!("expected Int64, got {other:?}"),
	}
}

fn stage(id: EphemeralSubscriptionId, values: &[i64]) -> HashMap<EphemeralSubscriptionId, Vec<StagedCommit>> {
	let mut staged = HashMap::new();
	staged.insert(
		id,
		values.iter()
			.copied()
			.map(|value| {
				let layout = RowLayout::overlay([(
					"v".to_string(),
					FieldType {
						value_type: ValueType::Int64,
						optional: false,
						bytes_max: None,
						dictionary_id: None,
						sumtype: None,
						none_only: false,
					},
				)])
				.unwrap();
				vec![StagedBatch {
					op: ChangeOp::Insert,
					layout: Arc::new(layout),
					rows: vec![Row::new(Default::default(), vec![Value::Int64(value)].into())],
					numbers: None,
					lease: None,
				}]
			})
			.collect(),
	);
	staged
}

struct Fixture {
	store: Arc<EphemeralSubscriptionStore>,
	registry: Arc<EphemeralSubscriptionRegistry<RecordingSink>>,
	poller: StoreBackedPoller,
	sink: RecordingSink,
	id: EphemeralSubscriptionId,
	_db: TestDb,
}

fn fixture(warming: bool) -> Fixture {
	let clock = Clock::Mock(MockClock::from_millis(1000));
	let rng = Rng::seeded(42);

	let store = Arc::new(EphemeralSubscriptionStore::new(StoreCapacity::new(64)));
	let id = store.next_id();
	store.register(id);

	let registry = Arc::new(EphemeralSubscriptionRegistry::<RecordingSink>::new(clock.clone()));
	let sink = RecordingSink::new();
	registry.ephemeral_subscribe(
		id,
		Uuid7::generate(&clock, &rng),
		sink.clone(),
		(),
		warming,
		Duration::zero(),
		Duration::zero(),
	);

	let db = TestDb::memory();
	let service = db
		.engine()
		.services()
		.ioc
		.resolve::<EphemeralSubscriptionServiceRef>()
		.expect("the database registers a subscription service");
	let poller = StoreBackedPoller::new(store.clone(), service, 100);
	Fixture {
		store,
		registry,
		poller,
		sink,
		id,
		_db: db,
	}
}

#[test]
fn a_staged_batch_reaches_the_sink_through_the_poller() {
	// The poller is the only thing joining the store to a sink. Every other test in this crate
	// observes delivery by reaching into the store directly, so without this one the entire
	// store-to-sink leg can be dead while the suite stays green.
	let f = fixture(false);

	f.store.commit_staged(stage(f.id, &[7, 8]));
	f.poller.poll_all(f.registry.as_ref());

	assert_eq!(f.sink.values(), vec![7, 8], "the poller must carry staged batches all the way to the sink");
	assert_eq!(f.store.pending_commits(), 0, "and must leave nothing behind in the store");
}

#[test]
fn a_warming_ephemeral_subscription_holds_its_changes_until_it_is_promoted() {
	// Pushing live changes ahead of the snapshot, or dropping them at promote, breaks the hydration hand-off.
	let f = fixture(true);

	f.store.commit_staged(stage(f.id, &[1, 2]));
	f.poller.poll_all(f.registry.as_ref());
	assert!(f.sink.values().is_empty(), "a warming subscription must not reach the sink yet");

	f.registry.promote_to_live(f.id);
	assert!(f.sink.values().is_empty(), "promotion queues the buffered changes, the next flush sends them");
	f.registry.flush();
	assert_eq!(f.sink.values(), vec![1, 2], "promotion must release the buffered changes, in order");
}
