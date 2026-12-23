// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	thread::{spawn, yield_now},
};

use super::*;

#[test]
fn a_backfill_larger_than_the_batch_size_is_exact_and_readers_never_see_part_of_it() {
	// A commit per chunk shows a reader a partial view; a chunk dropped at a boundary shows a missing row.
	let db = memory_with(4);
	db.admin(&format!("CREATE DEFERRED VIEW bf::early {{ {COLUMNS} }} AS {{ FROM bf::src }}"));
	run(&db, &bulk("bf::src"));
	settle(&db);
	let live = 30;
	assert_eq!(rows(&db, "FROM bf::src", Cols::User).len(), live, "precondition: 40 inserted, 10 deleted");
	follows_the_source(&db, "bf::early", "FROM bf::src", Cols::WithRownum, "after the bulk load, fed live");

	let watcher = Arc::new(Watcher {
		engine: Mutex::new(Some(db.engine().clone())),
		view: "bf::late".to_string(),
		seen: Mutex::new(Vec::new()),
	});
	db.engine().ioc().register_service(InstalledScanHooks(watcher.clone()));
	db.admin(&format!("CREATE DEFERRED VIEW bf::late {{ {COLUMNS} }} AS {{ FROM bf::src }}"));

	let stop = Arc::new(AtomicBool::new(false));
	let reader = {
		let engine = db.engine().clone();
		let stop = stop.clone();
		spawn(move || {
			let mut seen = BTreeSet::new();
			while !stop.load(Ordering::SeqCst) {
				seen.insert(count(&engine, "FROM bf::late"));
				sleep(Duration::from_milliseconds_const(1).to_std());
			}
			// Without this read, a reader paused before the commit never sees the full view.
			seen.insert(count(&engine, "FROM bf::late"));
			seen
		})
	};
	follows_the_source(&db, "bf::late", "FROM bf::src", Cols::WithRownum, "right after the late create");
	agree(&db, "bf::early", "bf::late", Cols::WithRownum, "right after the late create");
	stop.store(true, Ordering::SeqCst);
	let polled = reader.join().expect("the polling reader");
	watcher.engine.lock().take();

	let seen = watcher.seen.lock().clone();
	let chunks = live.div_ceil(4);
	assert!(
		seen.len() >= chunks,
		"30 live rows at batch size 4 need at least {chunks} pulls, so at least that many mid-backfill reads: {seen:?}"
	);
	assert!(
		seen.iter().all(|read| *read == Ok(0)),
		"a read between chunks must see the view empty until the one commit at the end: {seen:?}"
	);
	let allowed: BTreeSet<Result<usize, String>> = [Ok(0), Ok(live)].into_iter().collect();
	assert!(polled.is_subset(&allowed), "a concurrent reader saw a partial view: {polled:?}");
	assert!(polled.contains(&Ok(live)), "the concurrent reader never saw the full view: {polled:?}");
}

#[test]
fn a_backfill_holds_the_lowest_checkpoint_at_v_until_its_checkpoint_commits() {
	// With no lowest checkpoint at V between the snapshot and the checkpoint, commit log gc can collect the changes
	// after V.
	let db = memory();
	run(&db, &bulk("bf::src"));
	let lowest_checkpoints = Arc::new(LowestCheckpoints {
		engine: Mutex::new(Some(db.engine().clone())),
		seen: Mutex::new(Vec::new()),
	});
	db.engine().ioc().register_service(InstalledScanHooks(lowest_checkpoints.clone()));
	let stop = Arc::new(AtomicBool::new(false));
	let (started, sampling) = channel();
	let sampler = {
		let store = db.engine().operator_state();
		let stop = stop.clone();
		spawn(move || {
			let sample = || store.lowest_checkpoint().map_err(|error| format!("{error:?}"));
			let mut changes = vec![sample()];
			started.send(()).expect("the test waits for the first sample");
			while !stop.load(Ordering::SeqCst) {
				let read = sample();
				if changes.last() != Some(&read) {
					changes.push(read);
				}
				yield_now();
			}
			changes
		})
	};
	sampling.recv_timeout(TIMEOUT.to_std())
		.expect("precondition: the lowest checkpoint sampler must run before the create");
	db.admin(&format!("CREATE DEFERRED VIEW bf::late {{ {COLUMNS} }} AS {{ FROM bf::src }}"));
	follows_the_source(&db, "bf::late", "FROM bf::src", Cols::WithRownum, "right after the late create");
	let flow = only_flow(&db);
	let committed =
		db.poll_until(|| checkpoint(&db, flow), TIMEOUT).expect("the backfill never committed a checkpoint");
	stop.store(true, Ordering::SeqCst);
	let changes = sampler.join().expect("the lowest checkpoint sampler");
	lowest_checkpoints.engine.lock().take();

	let late = view_object(&db, "late");
	let first = db
		.poll_until(|| stamps(&db, late).first().copied(), TIMEOUT)
		.expect("the backfill commit never reached the commit queue");
	let v = CommitVersion(first.source.0);
	assert!(committed >= v, "precondition: the checkpoint {committed:?} must be at or past V {v:?}");
	let seen = lowest_checkpoints.seen.lock().clone();
	assert!(!seen.is_empty(), "precondition: the backfill must have opened and pulled its source");
	assert!(
		seen.iter().all(|read| matches!(read, Ok(Some(lowest)) if *lowest <= v)),
		"while the backfill scans, the lowest checkpoint must hold at or below V {v:?}: {seen:?}"
	);
	assert_eq!(
		changes.first(),
		Some(&Ok(None)),
		"precondition: before the create no flow holds a lowest checkpoint: {changes:?}"
	);
	assert!(
		changes.iter().skip(1).all(|read| matches!(read, Ok(Some(_)))),
		"once held, the lowest checkpoint must never lapse before the checkpoint commits: {changes:?}"
	);

	db.command("INSERT bf::src [{ id: 99, g: 1, sym: 'z', v: 99 }]");
	settle(&db);
	let moved = db.await_value(true, TIMEOUT, || {
		checkpoint(&db, flow)
			.is_some_and(|checkpoint| checkpoint > v && lowest_checkpoint(&db) == Some(checkpoint))
	});
	assert!(
		moved,
		"after the backfill commits, the lowest checkpoint must follow the checkpoint past V {v:?}: lowest checkpoint {:?}, checkpoint {:?}",
		lowest_checkpoint(&db),
		checkpoint(&db, flow)
	);
}
