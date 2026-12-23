// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::thread::spawn;

use super::*;

#[test]
fn a_key_is_in_the_filter_before_the_flush_lets_go_of_it() {
	// Adding keys after settle leaves a window where neither the buffer nor the filter holds a flushed row.
	let (config, _guard) = SqliteConfig::in_memory();
	first_life(&config, &inserts([1]));
	let settle = Arc::new(SettleGate::default());
	let system = ActorSystem::testing(Clock::testing());
	let store = open_probed(&system, &config, Arc::new(Gate::default()), FlushProbe::Testing(settle.clone()));
	assert!(found(&store, 1));
	wait_builds(&system, &store, 1);
	apply(&store, &inserts([2]));
	settle.armed.store(true, Ordering::SeqCst);
	let flusher = {
		let store = store.clone();
		spawn(move || store.flush_all())
	};
	settle.wait_reached();
	let seen = found(&store, 2);
	settle.release();
	flusher.join().unwrap();
	assert!(seen, "a key flushed and settled must already be in the filter");
}
