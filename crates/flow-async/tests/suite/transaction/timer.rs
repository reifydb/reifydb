// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	actors::pending::Pending, commit::tracker::WriteTracker, interface::catalog::flow::OperatorId,
	state::timer::TimerKind,
};
use reifydb_flow_async::{
	timer::{
		Timer, TimerDue,
		timers_per_scan::TimersPerScan,
		wheel::{DueTimers, TimerWheel},
	},
	transaction::{DeferredParams, FlowTransaction, deferred::DeferredTransaction, substrate::FlowSubstrate},
};
use reifydb_runtime::context::{
	RuntimeContext,
	clock::{Clock, MockClock},
	transaction::TransactionContext,
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::interceptor::interceptors::Interceptors;
use reifydb_value::{factory::time::at_millis, value::identity::IdentityId};

use crate::transaction::common::persist;

const NODE: OperatorId = OperatorId(1);
const NO_LIMIT: usize = usize::MAX;
const ARMED: u64 = TimersPerScan::MAX.timers() as u64 + 8;

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

fn deferred(engine: &TestEngine) -> DeferredTransaction {
	deferred_with_clock(engine, MockClock::from_millis(0))
}

fn deferred_with_clock(engine: &TestEngine, clock: MockClock) -> DeferredTransaction {
	let parent = engine.begin_admin(IdentityId::system()).unwrap();
	let version = parent.version();
	DeferredTransaction::new(DeferredParams {
		ctx: system_ctx(),
		version,
		pending: Pending::new(),
		query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		state_query: Some(parent.multi.begin_query(parent.multi.generate_transaction_id()).unwrap()),
		catalog: Catalog::testing(),
		interceptors: Interceptors::new(),
		clock: Clock::Mock(clock),
		substrate: FlowSubstrate::with_dictionary(
			engine.inner().dictionary_allocators(),
			engine.inner().operator_state(),
			WriteTracker::detached(),
		),
		lookup: None,
	})
}

fn commit_pending(engine: &TestEngine, txn: &mut impl FlowTransaction) {
	// Persists into the operator state store so a cold wheel resolves them from the store.
	let pending = txn.take_pending();
	persist(&engine.inner().operator_state(), &pending);
}

fn timer(millis: u64, kind: TimerKind, key: &str) -> Timer {
	Timer {
		due: at_millis(i64::try_from(millis).expect("test timer millis fits in i64")),
		kind,
		key: EncodedKey::new(key.as_bytes()),
	}
}

#[test]
fn a_timer_is_due_exactly_when_the_flow_watermark_reaches_it() {
	// Firing before the flow watermark reaches T seals unreached state - silent data loss.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "bucket")).unwrap();

	assert!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(4_999), NO_LIMIT, None).unwrap().timers.is_empty(),
		"must not fire early"
	);
	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(5_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::Seal, "bucket")]
	);
}

#[test]
fn rearming_a_unique_kind_moves_its_deadline_instead_of_minting_a_second_timer() {
	// ForgetPass is a sliding deadline that operators re-arm every batch as event time
	// advances. A wheel row is keyed by its instant, so without engine-owned identity each
	// re-arm abandons the previous instant instead of moving it, and the wheel settles at one
	// row per distinct arm across the whole horizon. Every due probe then scans that pile.
	// Only the newest deadline may survive, and it must be the one that fires.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "m")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(6_000, TimerKind::ForgetPass, "m")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(7_000, TimerKind::ForgetPass, "m")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(7_000, TimerKind::ForgetPass, "m")],
		"re-arming must move the one deadline, not leave the superseded instants armed"
	);
}

#[test]
fn a_backlog_kind_still_holds_every_instant_it_was_armed_at() {
	// Uniqueness has to be per kind, never universal. Seal timers are per bucket, so a flow
	// catching up after an outage legitimately holds many outstanding seals on one key;
	// collapsing those to the newest would silently drop every earlier bucket. This pins the
	// contrast against the ForgetPass case above so the policy cannot be widened by accident.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "m")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(6_000, TimerKind::Seal, "m")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::Seal, "m"), timer(6_000, TimerKind::Seal, "m")],
		"a backlog kind must keep every bucket it was armed for"
	);
}

#[test]
fn a_fired_unique_timer_can_be_armed_again_at_a_later_instant() {
	// take_due deletes the wheel row, so the identity entry has to go with it. Were it left
	// behind it would name an instant the wheel no longer holds: the next arm would try to
	// cancel a row that is not there, and a re-arm landing on that same stale instant would be
	// mistaken for "already armed" and skipped entirely, so the timer would never fire again.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "m")).unwrap();
	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(5_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::ForgetPass, "m")]
	);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "m")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::ForgetPass, "m")],
		"re-arming the instant that just fired must arm a live timer, not be skipped as a duplicate"
	);
}

#[test]
fn due_timers_return_in_at_then_kind_then_id_order() {
	// Due timers return in (at, kind, id) order, which is what makes a replay fire byte-identically.
	// That order falls out of the key encoding, so this pins the encoding too. The id is a hash of
	// the key, so "z" leads "a" at the same instant and kind: the tie break is the hash, not the key
	// bytes, and asserting the concrete order is what would catch the hash silently changing.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(7_000, TimerKind::RowTtl, "a")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::RowTtl, "a")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "z")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "a")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![
			timer(5_000, TimerKind::Seal, "z"),
			timer(5_000, TimerKind::Seal, "a"),
			timer(5_000, TimerKind::RowTtl, "a"),
			timer(7_000, TimerKind::RowTtl, "a"),
		]
	);
}

#[test]
fn arming_the_same_timer_twice_fires_once() {
	// Arming the same (at, kind, key) twice is an idempotent overwrite, so per-bucket coalescing
	// does not double-fire. The clock advances between the arms because the realistic bug is a
	// wall-time uniquifier leaking into the wheel key, which a stopped clock would hide.
	let engine = TestEngine::new();
	let clock = MockClock::from_millis(0);
	let mut txn = deferred_with_clock(&engine, clock.clone());

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::RowTtl, "group")).unwrap();
	clock.advance_millis(250);
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::RowTtl, "group")).unwrap();

	assert_eq!(TimerWheel::take_due(NODE, &mut txn, at_millis(5_000), NO_LIMIT, None).unwrap().timers.len(), 1);
}

#[test]
fn a_capped_take_drains_the_earliest_first_and_leaves_the_rest_armed() {
	// A flow catching up after an outage has every bucket due at once, so a take must be
	// bounded. The cap has to cut in firing order - an arbitrary subset seals a later instant
	// before an earlier one - and must leave the remainder armed rather than dropping it.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	for at_ms in [9_000u64, 5_000, 7_000] {
		TimerWheel::arm(NODE, &mut txn, &timer(at_ms, TimerKind::Seal, "b")).unwrap();
	}

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), 2, None).unwrap().timers,
		vec![timer(5_000, TimerKind::Seal, "b"), timer(7_000, TimerKind::Seal, "b")],
		"a capped take must drain in firing order, earliest first"
	);
	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(9_000, TimerKind::Seal, "b")],
		"what the cap left behind must still be armed for the next round"
	);
}

#[test]
fn a_disarmed_timer_does_not_fire_and_its_replacement_does() {
	// Sealing is activity-based, so every window kind re-arms as its last event time rises;
	// without an exact disarm the wheel accumulates a dead timer per extension. The disarmed
	// instant is the earliest, so this also pins that the earliest-hint still finds the survivor.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "session")).unwrap();
	TimerWheel::disarm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "session")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(8_000, TimerKind::Seal, "session")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(9_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(8_000, TimerKind::Seal, "session")],
		"the superseded instant must not fire and the re-armed one must"
	);
}

#[test]
fn disarming_either_end_of_the_wheel_leaves_the_other_timer_firing() {
	// A disarm must remove exactly its own instant; taking the neighbour with it drops a seal silently.
	let engine = TestEngine::new();

	let mut txn = deferred(&engine);
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "a")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(8_000, TimerKind::Seal, "b")).unwrap();
	TimerWheel::disarm(NODE, &mut txn, &timer(8_000, TimerKind::Seal, "b")).unwrap();
	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(9_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::Seal, "a")],
		"disarming the later instant must leave the earlier one armed"
	);

	let mut txn = deferred(&engine);
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "a")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(8_000, TimerKind::Seal, "b")).unwrap();
	TimerWheel::disarm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "a")).unwrap();
	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(9_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(8_000, TimerKind::Seal, "b")],
		"disarming the earliest instant must leave the later one armed"
	);
}

#[test]
fn disarming_by_key_cancels_the_instant_the_index_names_and_spares_every_other_key() {
	// A disarm by key must follow the index, never the caller's memory, or the live 8_000 row survives.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "emptied")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(8_000, TimerKind::ForgetPass, "emptied")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(6_000, TimerKind::ForgetPass, "neighbour")).unwrap();

	TimerWheel::disarm_by_key(NODE, &mut txn, TimerKind::ForgetPass, &EncodedKey::new(b"emptied")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(6_000, TimerKind::ForgetPass, "neighbour")],
		"only the disarmed key's armed instant may go"
	);
}

#[test]
fn a_key_disarmed_by_key_can_be_armed_again_at_the_very_instant_it_held() {
	// An index left behind still names 5_000, so the next arm there is skipped as a duplicate and the group never
	// seals.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "refilled")).unwrap();
	TimerWheel::disarm_by_key(NODE, &mut txn, TimerKind::ForgetPass, &EncodedKey::new(b"refilled")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "refilled")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::ForgetPass, "refilled")],
		"a re-arm after a disarm by key must arm a live timer, not be swallowed as a duplicate"
	);
}

#[test]
fn disarming_an_unarmed_key_leaves_the_wheel_untouched() {
	// A group can be cleared in the batch that created it, so an unarmed key must disarm to nothing at all.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "armed")).unwrap();
	TimerWheel::disarm_by_key(NODE, &mut txn, TimerKind::ForgetPass, &EncodedKey::new(b"never-armed")).unwrap();

	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::ForgetPass, "armed")]
	);
}

#[test]
fn a_restart_does_not_fire_a_timer_disarmed_by_key() {
	// The cold wheel reads only the store, so a disarm that lived in RAM alone fires the emptied group again.
	let engine = TestEngine::new();

	let mut txn = deferred(&engine);
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::ForgetPass, "emptied")).unwrap();
	TimerWheel::disarm_by_key(NODE, &mut txn, TimerKind::ForgetPass, &EncodedKey::new(b"emptied")).unwrap();
	commit_pending(&engine, &mut txn);

	let mut cold_txn = deferred(&engine);
	assert!(TimerWheel::take_due(NODE, &mut cold_txn, at_millis(9_000), NO_LIMIT, None).unwrap().timers.is_empty());
}

#[test]
fn a_restart_does_not_fire_a_disarmed_timer() {
	// A disarm is durable, not a RAM-only retraction. A session extended just before a crash
	// would otherwise seal twice on restart, once for the superseded instant and once for the
	// live one, because the cold wheel reads only what the store holds.
	let engine = TestEngine::new();

	let mut txn = deferred(&engine);
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "session")).unwrap();
	TimerWheel::disarm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "session")).unwrap();
	commit_pending(&engine, &mut txn);

	let mut cold_txn = deferred(&engine);
	assert!(
		TimerWheel::take_due(NODE, &mut cold_txn, at_millis(9_000), NO_LIMIT, None).unwrap().timers.is_empty(),
		"a disarm that only lived in RAM lets the superseded timer survive the restart"
	);
}

#[test]
fn take_due_removes_what_it_returns_and_keeps_the_rest() {
	// take_due removes what it returns inside the same transaction, so exactly-once rests on the
	// removal committing atomically with the firing's effects.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "due")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(9_000, TimerKind::Seal, "later")).unwrap();

	assert_eq!(TimerWheel::take_due(NODE, &mut txn, at_millis(6_000), NO_LIMIT, None).unwrap().timers.len(), 1);
	assert!(TimerWheel::take_due(NODE, &mut txn, at_millis(6_000), NO_LIMIT, None).unwrap().timers.is_empty());
	assert_eq!(
		TimerWheel::take_due(NODE, &mut txn, at_millis(9_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(9_000, TimerKind::Seal, "later")]
	);
}

#[test]
fn a_restart_still_fires_persisted_timers() {
	// Armed timers are state, not RAM: a restart must fire what was armed before the crash or
	// every in-flight window seal and drop deadline dies with the process.
	let engine = TestEngine::new();

	let mut txn = deferred(&engine);
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "bucket")).unwrap();
	commit_pending(&engine, &mut txn);

	let mut cold_txn = deferred(&engine);
	assert_eq!(
		TimerWheel::take_due(NODE, &mut cold_txn, at_millis(5_000), NO_LIMIT, None).unwrap().timers,
		vec![timer(5_000, TimerKind::Seal, "bucket")]
	);
}

fn due(millis: i64) -> TimerDue {
	TimerDue {
		operator_id: NODE,
		due: at_millis(millis),
	}
}

#[test]
fn a_take_reports_the_earliest_instant_it_left_behind_not_the_latest() {
	// the report must name the first survivor in wheel order, otherwise the registry skips every timer before it
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	for at_ms in [9_000u64, 5_000, 7_000] {
		TimerWheel::arm(NODE, &mut txn, &timer(at_ms, TimerKind::Seal, "b")).unwrap();
	}

	let DueTimers {
		timers: fired,
		next,
		..
	} = TimerWheel::take_due(NODE, &mut txn, at_millis(0), NO_LIMIT, None).unwrap();

	assert!(fired.is_empty(), "a flow watermark below every armed instant must fire nothing");
	assert_eq!(next, Some(at_millis(5_000)));
}

#[test]
fn a_take_reports_nothing_armed_once_the_wheel_is_drained() {
	// none is what authorises dropping the registry entry, so an operator holding nothing must never report an
	// instant
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	assert_eq!(TimerWheel::take_due(NODE, &mut txn, at_millis(5_000), NO_LIMIT, None).unwrap().next, None);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "b")).unwrap();
	let DueTimers {
		timers: fired,
		next,
		..
	} = TimerWheel::take_due(NODE, &mut txn, at_millis(5_000), NO_LIMIT, None).unwrap();

	assert_eq!(fired.len(), 1);
	assert_eq!(next, None, "a wheel drained by the take itself must report nothing armed");
}

#[test]
fn a_take_reports_an_instant_no_flow_watermark_has_reached() {
	// the scan must run past the flow watermark, otherwise a far-future timer reads as nothing armed and is dropped
	// for good
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(10_000_000_000, TimerKind::Seal, "distant")).unwrap();

	let DueTimers {
		timers: fired,
		next,
		..
	} = TimerWheel::take_due(NODE, &mut txn, at_millis(9_000), NO_LIMIT, None).unwrap();

	assert!(fired.is_empty());
	assert_eq!(next, Some(at_millis(10_000_000_000)));
}

#[test]
fn a_capped_take_reports_a_leftover_that_is_already_due() {
	// a cap leaves due instants armed, so reporting none here drops the entry and the remainder never fires
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	for at_ms in [9_000u64, 5_000, 7_000] {
		TimerWheel::arm(NODE, &mut txn, &timer(at_ms, TimerKind::Seal, "b")).unwrap();
	}

	let DueTimers {
		timers: fired,
		next,
		..
	} = TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), 2, None).unwrap();

	assert_eq!(fired.len(), 2);
	assert_eq!(next, Some(at_millis(9_000)));
	assert!(
		next.is_some_and(|due| due <= at_millis(10_000)),
		"a capped take must report its leftover as still due"
	);

	let DueTimers {
		timers: rest,
		next,
		..
	} = TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap();

	assert_eq!(rest, vec![timer(9_000, TimerKind::Seal, "b")], "the next round must fire what the cap left behind");
	assert_eq!(next, None);
}

#[test]
fn next_due_stored_ignores_an_arm_that_has_not_been_committed() {
	// the load-time peek must read the store alone, otherwise a rebuild would credit arms that no restart can see
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "b")).unwrap();
	assert_eq!(TimerWheel::next_due_stored(NODE, &engine.inner().operator_state()).unwrap(), None);

	commit_pending(&engine, &mut txn);

	assert_eq!(TimerWheel::next_due_stored(NODE, &engine.inner().operator_state()).unwrap(), Some(due(5_000)));
}

#[test]
fn next_due_stored_reports_the_earliest_committed_instant() {
	// a rebuilt entry must name the earliest persisted instant, otherwise a reloaded flow skips timers it already
	// owed
	let engine = TestEngine::new();

	let mut txn = deferred(&engine);
	TimerWheel::arm(NODE, &mut txn, &timer(9_000, TimerKind::Seal, "b")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(5_000, TimerKind::Seal, "b")).unwrap();
	TimerWheel::arm(NODE, &mut txn, &timer(7_000, TimerKind::Seal, "b")).unwrap();
	commit_pending(&engine, &mut txn);

	assert_eq!(TimerWheel::next_due_stored(NODE, &engine.inner().operator_state()).unwrap(), Some(due(5_000)));
}

#[test]
fn an_uncapped_take_still_bounds_what_it_pulls_and_leaves_the_rest_armed() {
	// The wheel is scanned from its first key, so a take that asks for its whole budget pulls every
	// armed row to fire a handful. The scan must stay bounded regardless of the caller's budget, cut
	// in firing order, and name the first instant it did not take: a next of none drops the operator
	// from the registry and the remainder never fires.
	let engine = TestEngine::new();
	let mut txn = deferred(&engine);

	for step in 0..ARMED {
		TimerWheel::arm(NODE, &mut txn, &timer(1_000 + step, TimerKind::Seal, "b")).unwrap();
	}

	let DueTimers {
		timers: first,
		next,
		..
	} = TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap();
	assert!(
		(first.len() as u64) < ARMED,
		"an uncapped budget must not turn into an unbounded scan, took {} of {}",
		first.len(),
		ARMED
	);
	assert_eq!(
		next,
		Some(at_millis(1_000 + first.len() as i64)),
		"the bound must report the earliest instant it left behind, not none"
	);

	let mut drained: Vec<u64> = first.iter().map(|timer| timer.due.to_millis() as u64).collect();
	loop {
		let batch = TimerWheel::take_due(NODE, &mut txn, at_millis(10_000), NO_LIMIT, None).unwrap().timers;
		if batch.is_empty() {
			break;
		}
		drained.extend(batch.iter().map(|timer| timer.due.to_millis() as u64));
	}

	assert_eq!(
		drained,
		(0..ARMED).map(|step| 1_000 + step).collect::<Vec<u64>>(),
		"successive takes must reach every armed instant exactly once, in firing order"
	);
}
