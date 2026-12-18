// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Barrier, thread, thread::sleep};

use reifydb::{
	ConfigKey, Frame, IdentityId, Params, Value,
	runtime::{
		context::clock::Clock,
		sync::{mutex::Mutex, waiter::WaiterHandle},
	},
	testing::db::TestDb,
	value::value::duration::Duration,
};
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_test_harness::engine::AsEngine;
use reifydb_value::error::ValueError;

const ORDERED: &str = r#"CREATE QUEUE test::jobs { id: int32, tenant: utf8 } WITH {
	fifo: { ordered_by: tenant },
	retry: { attempts: 5, backoff: 50ms }
}"#;

const RACERS: usize = 8;
const POLL_STEP: Duration = Duration::from_milliseconds_const(20);

fn built_db() -> TestDb {
	// the lease timeout interval must be set before boot: the lifecycle actor reads it once to schedule its timer.
	TestDb::builder().running_clock().memory(|builder| {
		builder.with_config(ConfigKey::QueueLeaseTimeoutInterval, Value::duration_milliseconds(50))
	})
}

fn seeded_db(attempts: u32) -> TestDb {
	let db = built_db();
	db.admin("CREATE NAMESPACE test");
	db.admin(&format!(r#"CREATE QUEUE test::jobs {{ id: int32 }} WITH {{
			fifo: {{}},
			retry: {{ attempts: {attempts}, backoff: 50ms }}
		}}"#));
	db.command("INSERT test::jobs [{ id: 1 }]");
	db
}

fn seeded_ordered_db() -> TestDb {
	let db = built_db();
	db.admin("CREATE NAMESPACE test");
	db.admin(ORDERED);
	db.command(r#"INSERT test::jobs [{ id: 1, tenant: "acme" }, { id: 2, tenant: "acme" }]"#);
	db
}

fn column(frames: &[Frame], name: &str) -> Value {
	frame_column(&frames.first().expect("no frame"), name)
		.expect("the column reads")
		.unwrap_or_else(|| panic!("no `{name}` column"))[0]
		.clone()
}

fn utf8(frames: &[Frame], name: &str) -> String {
	match column(frames, name) {
		Value::Utf8(s) => s,
		other => panic!("{name} must be Utf8, got {other:?}"),
	}
}

fn uint32(frames: &[Frame], name: &str) -> u32 {
	match column(frames, name) {
		Value::Uint32(v) => v,
		other => panic!("{name} must be Uint32, got {other:?}"),
	}
}

fn uint64(frames: &[Frame], name: &str) -> u64 {
	match column(frames, name) {
		Value::Uint64(v) => v,
		other => panic!("{name} must be Uint64, got {other:?}"),
	}
}

fn int32(frames: &[Frame], name: &str) -> i32 {
	match column(frames, name) {
		Value::Int32(v) => v,
		other => panic!("{name} must be Int32, got {other:?}"),
	}
}

fn try_claim(db: &TestDb, worker: &str, lease_ms: u64) -> Option<Vec<Frame>> {
	let frames =
		db.command(&format!(r#"CALL queue::claim("{worker}", "test::jobs", 1, duration::millis({lease_ms}))"#));
	if frames.first().map(|f| f.row_count()).unwrap_or(0) == 0 {
		None
	} else {
		Some(frames)
	}
}

fn ack(db: &TestDb, token: &str) -> String {
	utf8(&db.command(&format!(r#"CALL queue::ack("{token}")"#)), "status")
}

fn extend(db: &TestDb, token: &str, ttl_ms: u64) {
	db.command(&format!(r#"CALL queue::extend("{token}", duration::millis({ttl_ms}))"#));
}

fn depth_and_in_flight(db: &TestDb) -> (u64, u64) {
	let frames = db.query(r#"FROM system::queues FILTER { name == "jobs" } MAP { depth, in_flight }"#);
	(uint64(&frames, "depth"), uint64(&frames, "in_flight"))
}

#[test]
fn a_late_ack_after_lease_expiry_and_reassignment_is_rejected_as_stale() {
	let db = seeded_db(5);

	// worker-a claims the only item, then never acks - it must never be able to finish work again.
	let first = try_claim(&db, "worker-a", 100).expect("must claim the only item");
	let stale_token = utf8(&first, "token");
	assert_eq!(uint32(&first, "attempt"), 1);

	// the lease timeout task (sped up above) must return the expired lease to the ready set on its own.
	let second = db
		.poll_until(|| try_claim(&db, "worker-b", 30_000), Duration::from_seconds_const(5))
		.expect("the lease timeout task must return the expired lease within the timeout");
	assert_eq!(uint32(&second, "attempt"), 2, "reassignment must be recorded as a fresh attempt");

	// worker-a's ack finally arrives, addressed to the attempt it no longer holds.
	assert_eq!(
		ack(&db, &stale_token),
		"stale",
		"a late ack naming a superseded attempt must be rejected, not applied"
	);

	// the current holder must be unaffected by the superseded worker's stale ack.
	let live_token = utf8(&second, "token");
	assert_eq!(ack(&db, &live_token), "ok", "the current holder's ack must still succeed");

	// exactly one completion, never a resurrected or double-processed item.
	assert_eq!(depth_and_in_flight(&db), (0, 0));
}

#[test]
fn repeated_crashes_exhaust_the_retry_budget_and_an_operator_replays_the_dead_item() {
	let db = seeded_db(2);

	// attempt 1 crashes; the lease timeout task must redeliver it as attempt 2, spending one unit of budget.
	let first = try_claim(&db, "doomed-1", 100).expect("must claim the only item");
	let item = uint64(&first, "item");
	assert_eq!(uint32(&first, "attempt"), 1);
	let second = db
		.poll_until(|| try_claim(&db, "doomed-2", 100), Duration::from_seconds_const(5))
		.expect("the first crash must time out and be redelivered");
	assert_eq!(uint32(&second, "attempt"), 2);

	// attempt 2 crashes too - the budget of 2 is spent, so the lease timeout task must bury the item, not retry
	// again.
	assert!(
		db.poll_until(|| (depth_and_in_flight(&db) == (0, 0)).then_some(()), Duration::from_seconds_const(5))
			.is_some(),
		"the second crash must spend the last of the retry budget"
	);
	assert!(try_claim(&db, "prober", 30_000).is_none(), "a dead item must never be redelivered on its own");

	// an operator replays the dead item by its row number, restoring a fresh retry budget.
	let replayed = db.command(&format!(r#"CALL queue::replay("test::jobs", {item})"#));
	assert_eq!(utf8(&replayed, "state"), "ready", "a replayed item must return to the ready set");

	// a third worker now completes it normally, proving the replay is a real second chance.
	let third = db
		.poll_until(|| try_claim(&db, "worker-final", 30_000), Duration::from_seconds_const(5))
		.expect("the replayed item must be claimable again");
	assert_eq!(ack(&db, &utf8(&third, "token")), "ok");
	assert_eq!(depth_and_in_flight(&db), (0, 0));
}

#[test]
fn a_worker_that_extends_before_the_deadline_survives_the_lease_timeout_sweep() {
	let db = seeded_db(5);

	// worker-a is alive but slow: it renews its lease well before the original deadline arrives.
	let claimed = try_claim(&db, "worker-a", 150).expect("must claim the only item");
	let token = utf8(&claimed, "token");
	extend(&db, &token, 5_000);

	// several lease timeout sweeps must cross the ORIGINAL deadline without touching the extended lease.
	sleep(Duration::from_milliseconds_const(400).to_std());
	assert!(try_claim(&db, "worker-b", 30_000).is_none(), "an extended lease must never be claimed again early");

	// worker-a finishes normally, proving the lease and its attempt count survived untouched.
	assert_eq!(ack(&db, &token), "ok", "the original attempt must still be live after the extension");
	assert_eq!(depth_and_in_flight(&db), (0, 0));
}

#[test]
fn several_workers_racing_a_timed_out_lease_receive_it_exactly_once() {
	let db = seeded_db(5);

	// worker-a claims the only item and crashes; the race starts once the lease timeout task puts it back.
	let first = try_claim(&db, "worker-a", 100).expect("must claim the only item");
	assert_eq!(uint32(&first, "attempt"), 1);

	let winners: Mutex<Vec<u32>> = Mutex::new(Vec::new());
	let barrier = Barrier::new(RACERS);

	// TestDb is not Sync (it owns boxed subsystems); the racers share the underlying engine instead.
	let engine = db.engine();
	thread::scope(|scope| {
		for racer in 0..RACERS {
			let (winners, barrier) = (&winners, &barrier);
			scope.spawn(move || {
				barrier.wait();
				let claim = || {
					let r = engine.command_as(
						IdentityId::system(),
						&format!(
							r#"CALL queue::claim("racer-{racer}", "test::jobs", 1, duration::millis(30000))"#
						),
						Params::None,
					);
					if let Some(e) = r.error {
						panic!("command failed: {e:?}");
					}
					if r.frames.first().map(|f| f.row_count()).unwrap_or(0) == 0 {
						None
					} else {
						Some(r.frames)
					}
				};
				let pause = WaiterHandle::on_clock(Clock::Real);
				let deadline = Clock::Real.instant() + Duration::from_seconds_const(2);
				let won = loop {
					if let Some(frames) = claim() {
						break Some(frames);
					}
					if Clock::Real.instant() >= deadline {
						break None;
					}
					pause.wait_timeout(POLL_STEP);
				};
				if let Some(frames) = won {
					winners.lock().push(uint32(&frames, "attempt"));
				}
			});
		}
	});

	let winners = take(&mut *winners.lock());
	assert_eq!(winners.len(), 1, "the timed-out lease must go to exactly one racer, never zero and never many");
	assert_eq!(winners[0], 2, "the winning claim must be recorded as a fresh attempt");
}

#[test]
fn a_crashed_worker_holding_the_head_of_a_key_keeps_its_sibling_parked_until_timed_out() {
	let db = seeded_ordered_db();

	// worker-a claims the head of tenant "acme"; its sibling must stay parked behind a live lease.
	let head = try_claim(&db, "worker-a", 100).expect("must claim the head of the key");
	assert_eq!(uint32(&head, "attempt"), 1);
	assert_eq!(int32(&head, "id"), 1);
	assert!(try_claim(&db, "worker-b", 30_000).is_none(), "a parked sibling must never bypass a live head lease");

	// the lease timeout task settles the crashed head - redelivery, not promotion, since the head never finished.
	let redelivered = db
		.poll_until(|| try_claim(&db, "worker-c", 30_000), Duration::from_seconds_const(5))
		.expect("the lease timeout task must return the head's expired lease");
	assert_eq!(uint32(&redelivered, "attempt"), 2, "redelivery of the head must be recorded as a fresh attempt");
	assert_eq!(int32(&redelivered, "id"), 1, "the redelivered item must be the original head, never its sibling");

	// only a terminal transition on the head may promote the parked sibling.
	assert_eq!(ack(&db, &utf8(&redelivered, "token")), "ok");
	let sibling = db
		.poll_until(|| try_claim(&db, "worker-d", 30_000), Duration::from_seconds_const(5))
		.expect("the sibling must be promoted once the head is done");
	assert_eq!(int32(&sibling, "id"), 2, "the promoted item must be the previously parked sibling");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<Vec<Value>>, ValueError> {
	let layout = rows_layout(&frame.layout, &frame.rows)?;
	let Some(column) = layout.columns().iter().find(|column| column.name == name) else {
		return Ok(None);
	};
	Ok(Some(frame.rows.iter().map(|row| row.value(column.slot)).collect()))
}
