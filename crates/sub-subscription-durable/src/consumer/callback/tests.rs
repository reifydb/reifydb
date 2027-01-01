// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::mpsc::channel,
	thread::yield_now,
	time::{Duration, Instant},
};

use reifydb_runtime::{shutdown::ShutdownErrors, sync::thread::Builder};

use super::{CallbackThreads, RunningThread};

fn running(job: impl FnOnce() + Send + 'static) -> RunningThread {
	let (handovers, _) = channel();
	RunningThread {
		handovers,
		handle: Builder::new().spawn(job).unwrap(),
	}
}

fn finished(job: impl FnOnce() + Send + 'static) -> RunningThread {
	let thread = running(job);
	let limit = Instant::now() + Duration::from_secs(20);
	while !thread.handle.is_finished() {
		assert!(Instant::now() < limit, "the thread must end by itself");
		yield_now();
	}
	thread
}

#[test]
fn a_new_thread_collects_the_finished_ones_and_keeps_the_running_one() {
	// A finished thread keeps its stack until it is joined, so without this every ended consumer costs memory.
	let threads = CallbackThreads::default();
	for _ in 0..3 {
		threads.add(finished(|| {}));
	}
	let (open, wait) = channel::<()>();
	threads.add(running(move || {
		let _ = wait.recv();
	}));
	assert_eq!(threads.0.lock().running.len(), 1, "only the running thread may be left");

	threads.add(finished(|| {}));
	assert_eq!(threads.0.lock().running.len(), 2, "a running thread must stay, otherwise no stop waits for it");

	drop(open);
	let mut errors = ShutdownErrors::new("test");
	threads.join(&mut errors);
	assert!(errors.finish().is_ok());
	assert!(threads.0.lock().running.is_empty());
}

#[test]
fn a_panic_collected_before_the_stop_still_fails_the_stop() {
	// The early join takes the panic out of the thread, so dropping it there would hide it for good.
	let threads = CallbackThreads::default();
	threads.add(finished(|| panic!("the callback failed")));
	threads.add(finished(|| {}));
	assert_eq!(threads.0.lock().running.len(), 1, "the panicked thread must be collected");

	let mut errors = ShutdownErrors::new("test");
	threads.join(&mut errors);
	let notes = errors.finish().expect_err("the stop must report the panic").diagnostic().notes;
	assert!(notes.iter().any(|note| note.contains("the callback failed")), "{notes:?}");
}
