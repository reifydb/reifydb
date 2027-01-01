// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::mpsc::{Receiver, Sender, channel},
	thread,
};

use super::*;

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
fn the_callback_runs_on_a_thread_of_its_own() {
	// User code must never run on a pool thread, otherwise a stuck callback takes that thread from everyone else.
	for acknowledge in [DurableAcknowledge::PerBatch, DurableAcknowledge::PerRecord] {
		let h = harness();
		let threads = Arc::new(Mutex::new(Vec::new()));
		let names = threads.clone();
		h.db.durable_consume_as_root(FEED, "w1", options(3, acknowledge), move |_| {
			names.lock().unwrap().push(thread::current().name().unwrap_or_default().to_string());
			DurableMark::Accept
		})
		.unwrap();

		h.insert(&[1, 2, 3, 4, 5, 6, 7]);
		h.insert(&[8]);

		h.await_counters("feed", |counters| counters.done == 8);
		let threads = threads.lock().unwrap();
		assert_eq!(threads.len(), 8, "{acknowledge:?}");
		assert!(threads.iter().all(|name| *name == format!("durable-callback {FEED}")), "{threads:?}");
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
