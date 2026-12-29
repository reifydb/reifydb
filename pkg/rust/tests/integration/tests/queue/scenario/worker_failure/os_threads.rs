// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{mem::take, sync::Barrier, thread};

use reifydb::{
	IdentityId, Params,
	runtime::{
		context::clock::Clock,
		sync::{mutex::Mutex, waiter::WaiterHandle},
	},
};

use super::*;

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
					if r.result_sets.first().map(|f| f.row_count()).unwrap_or(0) == 0 {
						None
					} else {
						Some(r.result_sets)
					}
				};
				let pause = WaiterHandle::on_clock(Clock::Real);
				let deadline = Clock::Real.instant() + Duration::from_seconds_const(2);
				let won = loop {
					if let Some(result_sets) = claim() {
						break Some(result_sets);
					}
					if Clock::Real.instant() >= deadline {
						break None;
					}
					pause.wait_timeout(POLL_STEP);
				};
				if let Some(result_sets) = won {
					winners.lock().push(uint32(&result_sets, "attempt"));
				}
			});
		}
	});

	let winners = take(&mut *winners.lock());
	assert_eq!(winners.len(), 1, "the timed-out lease must go to exactly one racer, never zero and never many");
	assert_eq!(winners[0], 2, "the winning claim must be recorded as a fresh attempt");
}
