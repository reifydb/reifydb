// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	sync::mpsc::{Receiver, channel},
	thread::{spawn, yield_now},
};

use reifydb::routine::abi::{
	Arity, Function, FunctionKind, Routine, RoutineInfo, context::FunctionContext, error::RoutineError,
};
use reifydb_model::common::SourceVersion;

use super::*;

const HOLD: Duration = Duration::from_seconds_const(1);

struct Gate {
	info: RoutineInfo,
	armed: AtomicBool,
	held: AtomicBool,
	opened: Mutex<Vec<bool>>,
	open: Mutex<Receiver<()>>,
}

impl<'a> Routine<FunctionContext<'a>> for Gate {
	fn info(&self) -> &RoutineInfo {
		&self.info
	}

	fn return_type(&self, input_types: &[ValueType]) -> ValueType {
		input_types[0].clone()
	}

	fn execute(&self, _ctx: &mut FunctionContext<'a>, args: &[Value]) -> Result<Value, RoutineError> {
		if self.armed.swap(false, Ordering::SeqCst) {
			self.held.store(true, Ordering::SeqCst);
			let opened = self.open.lock().recv_timeout(TIMEOUT.to_std()).is_ok();
			self.opened.lock().push(opened);
		}
		Ok(args[0].clone())
	}
}

impl Function for Gate {
	fn kinds(&self) -> &[FunctionKind] {
		&[FunctionKind::Scalar]
	}

	fn arity(&self) -> Arity {
		Arity::Exact(1)
	}
}

struct HoldThenRefuse {
	target: Mutex<Option<ObjectId>>,
	held: AtomicBool,
	opens: Mutex<u32>,
	released: Mutex<Vec<bool>>,
	release: Mutex<Receiver<()>>,
}

impl ScanHooks for HoldThenRefuse {
	fn on_open(&self, source: ObjectId) -> Outcome {
		if *self.target.lock() != Some(source) {
			return Outcome::Land;
		}
		*self.opens.lock() += 1;
		if self.held.swap(true, Ordering::SeqCst) {
			return Outcome::Land;
		}
		let released = self.release.lock().recv_timeout(TIMEOUT.to_std()).is_ok();
		self.released.lock().push(released);
		Outcome::Err(refused())
	}
}

#[test]
fn a_backfill_larger_than_the_batch_size_is_exact_and_readers_never_see_part_of_it() {
	// A commit per chunk shows a reader a partial view; a chunk dropped at a boundary shows a missing row.
	let db = memory_with(4);
	db.admin(&format!("CREATE DEFERRED VIEW bf::early {{ {COLUMNS} }} AS {{ FROM bf::src }}"));
	run(&db, &bulk("bf::src"));
	db.await_all_flows_advancing(TIMEOUT);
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
	db.await_all_flows_advancing(TIMEOUT);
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

#[test]
fn a_late_view_reads_a_producer_past_v_when_the_producer_commits_a_write_at_or_below_v_after_v() {
	// Read at V the held row is missing, and the live hand-off drops it again as a change at or below V.
	let (open, opened) = channel();
	let gate = Arc::new(Gate {
		info: RoutineInfo::new("gate::pass"),
		armed: AtomicBool::new(false),
		held: AtomicBool::new(false),
		opened: Mutex::new(Vec::new()),
		open: Mutex::new(opened),
	});
	let function = gate.clone();
	let mut db = TestDb::builder()
		.running_clock()
		.with_config(ConfigKey::QueryRowBatchSize, Value::Uint16(4))
		.with_routines(move |routines| routines.register_function(function))
		.with_flow(|f| f)
		.memory();
	db.hold_commits();
	tables(&db);
	let reader = "{ id: int32, v: int32 } AS { FROM bf::p | filter { v > 20 } | map { id, v } }";
	db.admin(&format!(
		"CREATE DEFERRED VIEW bf::p {{ {COLUMNS} }} AS {{ FROM bf::src | map {{ id, g, sym, v: gate::pass(v) }} }}"
	));
	db.admin(&format!("CREATE DEFERRED VIEW bf::early {reader}"));
	db.await_all_flows_advancing(TIMEOUT);
	run(&db, &history("bf::src"));
	db.await_all_flows_advancing(TIMEOUT);
	let before = sorted(&["id=1,v=60", "id=2,v=80", "id=4,v=30", "id=5,v=70", "id=7,v=25"]);
	await_rows(&db, "FROM bf::early", Cols::User, &before, "after the history, fed live");

	gate.armed.store(true, Ordering::SeqCst);
	db.command("INSERT bf::src [{ id: 20, g: 2, sym: 't', v: 44 }]");
	assert!(
		db.await_value(true, TIMEOUT, || gate.held.load(Ordering::SeqCst)),
		"precondition: the producer must be held inside the slice of the write"
	);
	db.admin(&format!("CREATE DEFERRED VIEW bf::late {reader}"));
	let v = db.engine().current_version().expect("the current version");
	sleep(HOLD.to_std());
	assert!(
		!rows(&db, "FROM bf::p", Cols::User).iter().any(|row| row.contains("id=20,")),
		"precondition: at V the producer must not hold the held row yet"
	);
	open.send(()).expect("release the producer");

	let after = sorted(&["id=1,v=60", "id=2,v=80", "id=4,v=30", "id=5,v=70", "id=7,v=25", "id=20,v=44"]);
	await_rows(&db, "FROM bf::late", Cols::User, &after, "after the producer committed the held row past V");
	agree(&db, "bf::early", "bf::late", Cols::WithRownum, "after the producer committed the held row past V");
	assert_eq!(
		*gate.opened.lock(),
		vec![true],
		"the producer must be released by the test, not by the hold timeout"
	);
	let late = stamps(&db, view_object(&db, "late"));
	assert_eq!(
		late.first().map(|stamp| stamp.source),
		Some(SourceVersion::from(v)),
		"precondition: the late backfill must snapshot at its create, before the producer was released: {late:?}"
	);
	let produced = stamps(&db, view_object(&db, "p"));
	assert!(
		produced.iter().any(|stamp| stamp.commit > v && stamp.source <= SourceVersion::from(v)),
		"precondition: the producer must commit a write at or below V after V ({v:?}): {produced:?}"
	);
	for rql in later("bf::src") {
		db.command(&rql);
		agree(&db, "bf::early", "bf::late", Cols::WithRownum, &format!("after: {rql}"));
	}
}

#[test]
fn a_late_snapshot_join_over_a_late_view_whose_backfill_retried_keeps_v_and_equals_an_early_chain() {
	// A retry that snapshots past V stamps the producer past the consumer's cut, so the consumer reads it empty.
	let (release, parked) = channel();
	let hook = Arc::new(HoldThenRefuse {
		target: Mutex::new(None),
		held: AtomicBool::new(false),
		opens: Mutex::new(0),
		released: Mutex::new(Vec::new()),
		release: Mutex::new(parked),
	});
	let mut db = TestDb::builder()
		.running_clock()
		.with_config(ConfigKey::QueryRowBatchSize, Value::Uint16(4))
		.with_dependency(InstalledScanHooks(hook.clone()))
		.with_flow(|f| f)
		.memory();
	db.hold_commits();
	tables(&db);
	db.admin("CREATE TABLE bf::level { pool: utf8, px: int64 }");
	db.admin("CREATE TABLE bf::snap { pool: utf8 }");
	let curve = |name: &str| {
		format!(
			"CREATE DEFERRED VIEW bf::{name} {{ pool: utf8, usd: int64 }} AS {{ FROM bf::level MAP {{ pool, usd: px * 2 }} }}"
		)
	};
	let hop = |name: &str, over: &str| {
		format!(
			"CREATE DEFERRED VIEW bf::{name} {{ pool: utf8, usd: int64 }} AS {{ FROM bf::{over} MAP {{ pool, usd }} }}"
		)
	};
	let cost = |name: &str, over: &str| {
		format!(
			"CREATE DEFERRED VIEW bf::{name} {{ pool: utf8, usd: int64 }} AS {{ FROM bf::snap INNER JOIN {{ FROM bf::{over} }} AS c USING (pool, c.pool) WITH {{ emit: false, latest: true }} MAP {{ pool, usd: c_usd }} }}"
		)
	};
	let paired = sorted(&["pool=a,usd=20"]);

	db.admin(&curve("early_curve"));
	db.admin(&hop("early_curve2", "early_curve"));
	db.admin(&cost("early_cost", "early_curve2"));
	db.await_all_flows_advancing(TIMEOUT);
	db.command("INSERT bf::level [{ pool: 'a', px: 10 }]");
	db.command("INSERT bf::snap [{ pool: 'a' }]");
	db.await_all_flows_advancing(TIMEOUT);
	await_rows(&db, "FROM bf::early_cost", Cols::User, &paired, "after the rung and the header, fed live");

	db.admin(&curve("curve"));
	db.await_all_flows_advancing(TIMEOUT);
	await_rows(&db, "FROM bf::curve", Cols::User, &paired, "right after the first hop backfilled");
	*hook.target.lock() = Some(view_object(&db, "curve"));
	db.admin(&hop("curve2", "curve"));
	assert!(
		db.await_value(true, TIMEOUT, || hook.held.load(Ordering::SeqCst)),
		"precondition: the second hop's backfill must be parked in its scan of the first hop"
	);
	db.admin(&cost("cost", "curve2"));
	// Never wait on the consumer's snapshot itself: its cut must hold until the producer has committed.
	sleep(HOLD.to_std());
	// A commit after V that a retry at "current" would fold into the producer's backfill.
	db.command("INSERT bf::src [{ id: 1, g: 1, sym: 'a', v: 5 }]");
	let unrelated = db.engine().current_version().expect("the current version after the unrelated commit");
	release.send(()).expect("release the second hop's backfill into its refusal");
	db.await_all_flows_advancing(TIMEOUT);

	await_rows(&db, "FROM bf::curve2", Cols::User, &paired, "after the second hop's backfill retried");
	assert_eq!(
		*hook.released.lock(),
		vec![true],
		"the second hop must be released by the test, not by the hold timeout"
	);
	assert_eq!(
		*hook.opens.lock(),
		2,
		"precondition: the second hop must open the first hop exactly twice, the refused open and one retry"
	);
	let produced = stamps(&db, view_object(&db, "curve2"));
	assert!(
		produced.first().is_some_and(|stamp| stamp.source < SourceVersion::from(unrelated)),
		"the second hop's retry must keep its create version, below the unrelated commit ({unrelated:?}): {produced:?}"
	);
	agree(
		&db,
		"bf::early_cost",
		"bf::cost",
		Cols::User,
		"after its producer's backfill retried at its create version",
	);
}
