// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc, Mutex,
		mpsc::{Receiver, Sender, channel},
	},
	thread,
};

use reifydb::{DurableAcknowledge, DurableConsumeOptions, DurableMark, DurableRecord};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::{Value, duration::Duration, queue::claim_count::ClaimCount};

use crate::support::{FEED, LONG_LEASE, TIMEOUT, harness};

const QUIET: Duration = Duration::from_milliseconds_const(300);

type Seen = Arc<Mutex<Vec<(i32, u32)>>>;

fn options(batch: u32, acknowledge: DurableAcknowledge) -> DurableConsumeOptions {
	DurableConsumeOptions {
		batch: Some(ClaimCount::new(batch)),
		lease_ttl: Some(LONG_LEASE),
		acknowledge,
	}
}

fn id_and_attempt(record: &DurableRecord) -> (i32, u32) {
	match (record.value("id"), record.value("attempt")) {
		(Some(Value::Int32(id)), Some(Value::Uint32(attempt))) => (*id, *attempt),
		other => panic!("a record must carry its id and its attempt typed, got {other:?}"),
	}
}

fn await_seen(db: &TestDb, seen: &Seen, count: usize) -> Vec<(i32, u32)> {
	db.poll_until(
		|| {
			let seen = seen.lock().unwrap().clone();
			(seen.len() >= count).then_some(seen)
		},
		TIMEOUT,
	)
	.unwrap_or_else(|| panic!("expected {count} records, got {:?}", seen.lock().unwrap()))
}

struct Gate {
	reached: Receiver<i32>,
	open: Sender<()>,
}

fn gated() -> (Gate, impl Fn(&DurableRecord) -> DurableMark + Send + Sync + 'static) {
	// The callback stops at every record, so the test can read what was saved before that record.
	let (reached_tx, reached) = channel();
	let (open, open_rx) = channel();
	let open_rx = Mutex::new(open_rx);
	let callback = move |record: &DurableRecord| {
		reached_tx.send(id_and_attempt(record).0).unwrap();
		open_rx.lock().unwrap().recv().unwrap();
		DurableMark::Accept
	};
	(
		Gate {
			reached,
			open,
		},
		callback,
	)
}

impl Gate {
	fn await_record(&self, id: i32) {
		assert_eq!(self.reached.recv_timeout(TIMEOUT.to_std()).unwrap(), id);
	}

	fn pass(&self) {
		self.open.send(()).unwrap();
	}
}

#[test]
fn accepted_records_arrive_once_in_order_on_a_subscription_thread() {
	// Every batch must be answered before the next one, and user code must never run outside the subscription pool.
	for acknowledge in [DurableAcknowledge::PerBatch, DurableAcknowledge::PerRecord] {
		let h = harness();
		let seen = Seen::default();
		let threads = Arc::new(Mutex::new(Vec::new()));
		let (log, names) = (seen.clone(), threads.clone());
		let consumer =
			h.db.durable_consume_as_root(FEED, "w1", options(3, acknowledge), move |record| {
				names.lock().unwrap().push(thread::current().name().unwrap_or_default().to_string());
				log.lock().unwrap().push(id_and_attempt(record));
				DurableMark::Accept
			})
			.unwrap();
		assert_eq!(consumer.durable_consumer_id(), "d-1");

		h.insert(&[1, 2, 3, 4, 5, 6, 7]);
		h.insert(&[8]);

		let counters = h.await_counters("feed", |counters| counters.done == 8);
		assert_eq!((counters.depth, counters.in_flight, counters.dead), (0, 0, 0), "{acknowledge:?}");
		let want: Vec<(i32, u32)> = (1..=8).map(|id| (id, 1)).collect();
		assert_eq!(*seen.lock().unwrap(), want, "{acknowledge:?}");
		let threads = threads.lock().unwrap();
		assert!(threads.iter().all(|name| name.starts_with("subscription")), "{threads:?}");
	}
}

#[test]
fn per_batch_saves_nothing_until_the_batch_ends() {
	// The batch size is the most that comes back after a crash, so the save must sit exactly at its end.
	let h = harness();
	h.insert(&[1, 2, 3]);
	h.await_counters("feed", |counters| counters.depth == 3);
	let (gate, callback) = gated();
	h.db.durable_consume_as_root(FEED, "w1", options(2, DurableAcknowledge::PerBatch), callback).unwrap();

	gate.await_record(1);
	gate.pass();
	gate.await_record(2);
	h.db.idle_for_advancing(QUIET);
	let counters = h.counters("feed");
	assert_eq!((counters.done, counters.in_flight, counters.depth), (0, 2, 1));

	gate.pass();
	gate.await_record(3);
	assert_eq!(h.await_counters("feed", |counters| counters.done == 2).in_flight, 1);
	gate.pass();
	h.await_counters("feed", |counters| counters.done == 3);
}

#[test]
fn per_record_saves_each_answer_before_the_next_record() {
	// Without a save after every record, a crash at row 3 would bring rows 1 and 2 back.
	let h = harness();
	h.insert(&[1, 2, 3]);
	h.await_counters("feed", |counters| counters.depth == 3);
	let (gate, callback) = gated();
	h.db.durable_consume_as_root(FEED, "w1", options(3, DurableAcknowledge::PerRecord), callback).unwrap();

	for id in 1..=3 {
		gate.await_record(id);
		let saved = id as u64 - 1;
		let counters = h.await_counters("feed", |counters| counters.done == saved);
		assert_eq!(counters.in_flight, 3 - saved, "the rest of the batch must stay leased");
		gate.pass();
	}
	h.await_counters("feed", |counters| counters.done == 3);
}

#[test]
fn a_released_record_returns_and_a_rejected_one_does_not() {
	// A mark that is sent as another one would lose a record or retry it forever.
	for acknowledge in [DurableAcknowledge::PerBatch, DurableAcknowledge::PerRecord] {
		let h = harness();
		let seen = Seen::default();
		let log = seen.clone();
		h.db.durable_consume_as_root(FEED, "w1", options(10, acknowledge), move |record| {
			let (id, attempt) = id_and_attempt(record);
			log.lock().unwrap().push((id, attempt));
			match (id, attempt) {
				(1, 1) => DurableMark::Release,
				(2, _) => DurableMark::Reject,
				_ => DurableMark::Accept,
			}
		})
		.unwrap();
		h.insert(&[1, 2, 3]);

		let counters = h.await_counters("feed", |counters| counters.done == 2 && counters.dead == 1);
		assert_eq!((counters.depth, counters.in_flight), (0, 0), "{acknowledge:?}");
		let mut seen = seen.lock().unwrap().clone();
		seen.sort_unstable();
		assert_eq!(seen, [(1, 1), (1, 2), (2, 1), (3, 1)], "{acknowledge:?}");
	}
}

#[test]
fn dropping_the_handle_keeps_consuming_and_cancel_stops_it() {
	// A caller that ignores the handle must still get its records, and only a cancel may end them.
	let h = harness();
	let seen = Seen::default();
	let consume = |log: Seen| {
		h.db.durable_consume_as_root(FEED, "w1", DurableConsumeOptions::default(), move |record| {
			log.lock().unwrap().push(id_and_attempt(record));
			DurableMark::Accept
		})
		.unwrap()
	};
	drop(consume(seen.clone()));
	h.insert(&[1]);
	assert_eq!(await_seen(&h.db, &seen, 1), [(1, 1)]);
	h.await_counters("feed", |counters| counters.done == 1);

	let second = Seen::default();
	let consumer = consume(second.clone());
	h.insert(&[2]);
	assert_eq!(await_seen(&h.db, &second, 1), [(2, 1)]);
	h.await_counters("feed", |counters| counters.done == 2);

	consumer.durable_cancel();
	assert_eq!(h.live_consumers(), 0);
	h.insert(&[3]);
	h.db.idle_for_advancing(QUIET);
	assert_eq!(second.lock().unwrap().len(), 1, "a cancelled consumer must get no record");
	assert_eq!(h.counters("feed").depth, 1, "the record must wait for the next consumer");
	assert!(consumer.durable_close_reason().is_none(), "the caller asked for the close, so it needs no reason");
}

#[test]
fn a_cancel_inside_a_batch_stops_before_the_next_record() {
	// Without the check a cancelled consumer would still run the callback for the whole batch.
	let h = harness();
	h.insert(&[1, 2, 3]);
	h.await_counters("feed", |counters| counters.depth == 3);
	let (gate, callback) = gated();
	let consumer =
		h.db.durable_consume_as_root(FEED, "w1", options(3, DurableAcknowledge::PerRecord), callback).unwrap();

	gate.await_record(1);
	consumer.durable_cancel();
	gate.pass();

	assert!(gate.reached.recv_timeout(QUIET.to_std()).is_err(), "row 2 must never reach the callback");
}

#[test]
fn a_replaced_consumer_learns_why_it_was_closed() {
	// Nothing else tells the application that its callback will never run again.
	let h = harness();
	let accept = |_: &DurableRecord| DurableMark::Accept;
	let first = h.db.durable_consume_as_root(FEED, "w1", DurableConsumeOptions::default(), accept).unwrap();
	assert!(first.durable_close_reason().is_none());

	let second = h.db.durable_consume_as_root(FEED, "w2", DurableConsumeOptions::default(), accept).unwrap();

	let reason =
		h.db.poll_until(|| first.durable_close_reason().cloned(), TIMEOUT).expect("the takeover must be told");
	assert_eq!(reason.code, "DSUBS_006");
	assert!(second.durable_close_reason().is_none());
	assert_eq!(h.live_consumers(), 1);
}

#[test]
fn an_identity_without_a_connect_policy_is_refused() {
	// In process is no way around the policy: the same identity is refused over ws and grpc.
	let h = harness();
	let alice = h.alice();

	let refused =
		h.db.durable_consume_as(alice, FEED, "w1", DurableConsumeOptions::default(), |_| DurableMark::Accept)
			.err()
			.expect("alice holds no connect policy");

	assert!(refused.code.starts_with("POLICY_"), "{}", refused.code);
	assert_eq!(h.live_consumers(), 0);
}
