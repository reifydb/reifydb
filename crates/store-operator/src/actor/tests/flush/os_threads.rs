// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
#[allow(clippy::disallowed_methods)]
fn a_flush_waits_for_the_running_one_instead_of_taking_a_batch_beside_it() {
	let (store, storage, _guard) = store_fixture();
	put(&store, OP_A, key(1), row("first"));
	let (inside, release) = hold_persist(&store);

	let running = {
		let store = store.clone();
		thread::spawn(move || store.flush_all())
	};
	while !inside.load(Ordering::Acquire) {
		thread::yield_now();
	}

	put(&store, OP_A, key(2), row("second"));

	let ran = Arc::new(AtomicBool::new(false));
	let second = {
		let store = store.clone();
		let ran = Arc::clone(&ran);
		thread::spawn(move || {
			store.flush_all();
			ran.store(true, Ordering::Release);
		})
	};

	thread::sleep(Duration::from_milliseconds_const(50).to_std());
	assert!(
		!ran.load(Ordering::Acquire),
		"the second flush must wait while the first is still persisting; freezing beside a running \
		 flush replaces the frozen layer, and the first batch's rows are then invisible to every reader \
		 while also not durable"
	);
	assert_eq!(
		buffered(&store, OP_A, 1),
		BufferedState::Row(row("first")),
		"the running flusher's rows stay readable until it says they are durable"
	);

	release.store(true, Ordering::Release);
	running.join().expect("the running flush must finish");
	second.join().expect("the waiting flush must finish");

	assert_eq!(durable(&storage, OP_A, 1).as_deref(), Some("first"), "the first batch reached sqlite");
	assert_eq!(
		durable(&storage, OP_A, 2).as_deref(),
		Some("second"),
		"the waiting flush wrote what arrived while it waited; returning early instead would report \
		 a durable store to a shutdown that then closes the connection under the running flusher"
	);
}

#[test]
#[allow(clippy::disallowed_methods)]
fn a_write_proceeds_while_a_flush_is_persisting() {
	let (store, _storage, _guard) = store_fixture();
	put(&store, OP_A, key(1), row("first"));
	let (inside, release) = hold_persist(&store);

	let running = {
		let store = store.clone();
		thread::spawn(move || store.flush_all())
	};
	while !inside.load(Ordering::Acquire) {
		thread::yield_now();
	}

	let wrote = Arc::new(AtomicBool::new(false));
	let writer = {
		let store = store.clone();
		let wrote = Arc::clone(&wrote);
		thread::spawn(move || {
			put(&store, OP_A, key(2), row("second"));
			wrote.store(true, Ordering::Release);
		})
	};

	let deadline = Instant::now() + Duration::from_milliseconds_const(2_000).to_std();
	while !wrote.load(Ordering::Acquire) && Instant::now() < deadline {
		thread::yield_now();
	}
	assert!(
		wrote.load(Ordering::Acquire),
		"an apply must not wait for the sqlite commit; holding the drain guard across persist puts every \
		 operator-state write behind the whole drain instead of behind one commit"
	);

	release.store(true, Ordering::Release);
	running.join().expect("the running flush must finish");
	writer.join().expect("the writer must finish");

	let read = store.state_get(OP_A, &[GroupStateKey::bound_unchecked(key(2))]).unwrap().pop().flatten();
	assert_eq!(
		read.map(|row| body(&row)).as_deref(),
		Some("second"),
		"the write taken during the flush must survive the flush that ran beside it"
	);
}
