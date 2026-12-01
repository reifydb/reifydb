// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::factory::time::at_millis;

use super::*;
use crate::operator::state::tests::{MockStore, RecordedTimer};

fn ms(millis: u64) -> Duration {
	Duration::from_milliseconds_const(millis as i64)
}

fn key() -> EncodedKey {
	EncodedKey::new(b"window".as_slice())
}

fn rule() -> SealRule {
	SealRule::tumbling(ms(1_000), ms(200))
}

fn order(millis: i64) -> u64 {
	at_millis(millis).to_order()
}

#[test]
fn a_moved_earliest_due_disarms_the_instant_it_replaces() {
	let mut store = MockStore::recording_timers();

	rearm_seal(&mut store, rule(), &key(), Some(order(4_000)), Some(order(5_000))).unwrap();

	assert_eq!(
		store.timers(),
		&[
			RecordedTimer::disarmed(at_millis(5_201), TimerKind::Seal, key()),
			RecordedTimer::armed(at_millis(6_201), TimerKind::Seal, key()),
		]
	);
}

#[test]
fn an_unmoved_earliest_due_touches_no_timer_at_all() {
	let mut store = MockStore::recording_timers();

	rearm_seal(&mut store, rule(), &key(), Some(order(5_000)), Some(order(5_000))).unwrap();
	rearm_seal(&mut store, rule(), &key(), None, None).unwrap();

	assert!(store.timers().is_empty());
}

#[test]
fn a_first_indexed_window_arms_without_a_disarm() {
	let mut store = MockStore::recording_timers();

	rearm_seal(&mut store, rule(), &key(), None, Some(order(5_000))).unwrap();

	assert_eq!(store.timers(), &[RecordedTimer::armed(at_millis(6_201), TimerKind::Seal, key())]);
}

#[test]
fn forget_rearms_on_the_bare_span_and_never_on_the_seal_instant() {
	let mut store = MockStore::recording_timers();
	let gate = EvictionGate::new(ms(1_000));

	gate.rearm(&mut store, &key(), Some(order(4_000)), Some(order(5_000))).unwrap();

	assert_eq!(
		store.timers(),
		&[
			RecordedTimer::disarmed(at_millis(5_000), TimerKind::Seal, key()),
			RecordedTimer::armed(at_millis(6_000), TimerKind::Seal, key()),
		]
	);
}

#[test]
fn an_unchanged_oldest_coordinate_touches_no_timer_at_all() {
	let mut store = MockStore::recording_timers();
	let gate = EvictionGate::new(ms(1_000));

	gate.rearm(&mut store, &key(), Some(order(4_000)), Some(order(4_000))).unwrap();
	gate.rearm(&mut store, &key(), None, None).unwrap();

	assert!(store.timers().is_empty());
}

#[test]
fn a_group_that_empties_disarms_without_arming_anything_new() {
	let mut store = MockStore::recording_timers();
	let gate = EvictionGate::new(ms(1_000));

	gate.rearm(&mut store, &key(), Some(order(4_000)), None).unwrap();

	assert_eq!(store.timers(), &[RecordedTimer::disarmed(at_millis(5_000), TimerKind::Seal, key())]);
}

#[test]
fn an_index_that_empties_disarms_without_arming_anything_new() {
	let mut store = MockStore::recording_timers();

	rearm_seal(&mut store, rule(), &key(), None, Some(order(5_000))).unwrap();
	rearm_seal(&mut store, rule(), &key(), Some(order(5_000)), None).unwrap();

	assert_eq!(
		store.timers(),
		&[
			RecordedTimer::armed(at_millis(6_201), TimerKind::Seal, key()),
			RecordedTimer::disarmed(at_millis(6_201), TimerKind::Seal, key()),
		]
	);
}
