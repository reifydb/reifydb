// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::mpsc::{Sender as StdSender, channel},
	thread,
};

use reifydb_value::value::duration::Duration;

use super::*;

struct Job(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl Runnable for Job {
	fn run(self: Arc<Self>) {
		if let Some(job) = self.0.lock().take() {
			job();
		}
	}

	fn abandon(self: Arc<Self>) {
		drop(self.0.lock().take());
	}
}

fn job(f: impl FnOnce() + Send + 'static) -> Arc<dyn Runnable> {
	Arc::new(Job(Mutex::new(Some(Box::new(f)))))
}

fn report_thread(tx: StdSender<String>) -> impl FnOnce() + Send + 'static {
	move || {
		let _ = tx.send(thread::current().name().unwrap_or_default().to_string());
	}
}

#[test]
fn work_queued_behind_a_blocked_thread_runs_on_a_sleeping_sibling() {
	let group = WorkerGroup::new(2, "starve", COORDINATION_BATCH_SIZE);
	let (started_tx, started_rx) = channel();
	let (release_tx, release_rx) = channel::<()>();
	group.assign().push(job(move || {
		report_thread(started_tx)();
		let _ = release_rx.recv();
	}));
	let blocked_name = started_rx.recv().unwrap();
	let blocked: usize = blocked_name.strip_prefix("starve-").unwrap().parse().unwrap();
	let sibling = 1 - blocked;
	while !group.workers[sibling].is_sleeping() {
		thread::yield_now();
	}

	let (ran_tx, ran_rx) = channel();
	group.pin(blocked).push(job(report_thread(ran_tx)));
	let ran_on = ran_rx.recv_timeout(Duration::from_seconds_const(10).to_std());

	let _ = release_tx.send(());
	group.shutdown_and_join();
	assert_eq!(
		ran_on.as_deref(),
		Ok(format!("starve-{sibling}").as_str()),
		"a blocked thread never drains its queue, so its sleeping sibling must be woken to steal the item"
	);
}

#[test]
fn work_queued_on_a_sleeping_thread_runs() {
	let group = WorkerGroup::new(2, "own", COORDINATION_BATCH_SIZE);
	for worker in group.workers.iter() {
		while !worker.is_sleeping() {
			thread::yield_now();
		}
	}

	let (ran_tx, ran_rx) = channel();
	group.pin(0).push(job(report_thread(ran_tx)));
	let ran_on = ran_rx.recv_timeout(Duration::from_seconds_const(10).to_std());

	group.shutdown_and_join();
	assert!(
		ran_on.is_ok(),
		"a push to a sleeping owner skips the sibling wake, so the owner itself must run it: {ran_on:?}"
	);
}
