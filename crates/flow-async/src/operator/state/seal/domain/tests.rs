// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_model::{
	common::{OnEmpty, WindowSize},
	operator_with::{Windows, WithSpan},
	state::timer::StateStore,
};
use reifydb_value::factory::time::at_millis;

use super::*;
use crate::{
	operator::state::{
		seal::ledger::{FiredAt, seal_ledger_key},
		tests::{MockStore, RecordedTimer},
	},
	timer::Timer,
};

fn ms(millis: u64) -> Duration {
	Duration::from_milliseconds_const(millis as i64)
}

fn timer(millis: i64) -> Timer {
	Timer {
		due: DateTime::from_millis(millis),
		kind: TimerKind::Seal,
		key: EncodedKey::new(Vec::new()),
	}
}

fn decay_due(lag: Option<Duration>) -> DateTime {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(Duration::from_seconds(5).unwrap()),
				lag,
				pane: Some(Duration::from_seconds(1).unwrap()),
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	let settings = ByDateTime::window_settings_of(&with).unwrap();
	let mut store = MockStore::recording_timers();
	let oldest = ByDateTime(at_millis(1_000)).to_order();
	ByDateTime::rearm_decay(&mut store, settings.fixed_size(), settings.lag, None, Some(oldest)).unwrap();
	match store.timers() {
		[RecordedTimer::Armed(timer)] => timer.due,
		other => panic!("expected one armed decay timer, got {other:?}"),
	}
}

#[test]
fn a_lagged_rolling_decay_timer_fires_lag_later_than_an_unlagged_one() {
	let lag = Duration::from_seconds(2).unwrap();

	assert_eq!(decay_due(Some(lag)), decay_due(None).saturating_add(lag));
}

#[test]
fn observing_a_wall_clock_batch_arms_one_past_the_seal_span() {
	let mut store = MockStore::recording_timers();

	ByDateTime::observe(&mut store, ByDateTime(at_millis(5_000)), ms(200)).unwrap();

	assert_eq!(
		store.timers(),
		&[RecordedTimer::armed(at_millis(5_201), TimerKind::Seal, EncodedKey::new(Vec::new()))]
	);
}

#[test]
fn the_wall_clock_operator_watermark_merges_the_ledger_and_the_flow_watermark_upward() {
	let mut lagging_flow_watermark = MockStore::default().with_flow_watermark(at_millis(3_000));
	SealLedger::advance(&mut lagging_flow_watermark, FiredAt::of(&timer(9_000))).unwrap();

	let mut lagging_ledger = MockStore::default().with_flow_watermark(at_millis(9_000));
	SealLedger::advance(&mut lagging_ledger, FiredAt::of(&timer(3_000))).unwrap();

	assert_eq!(ByDateTime::operator_watermark(&mut lagging_flow_watermark).unwrap(), ByDateTime(at_millis(9_000)));
	assert_eq!(ByDateTime::operator_watermark(&mut lagging_ledger).unwrap(), ByDateTime(at_millis(9_000)));
}

#[test]
fn an_untouched_wall_clock_operator_has_its_operator_watermark_at_datetime_min() {
	let mut store = MockStore::default();

	assert_eq!(ByDateTime::operator_watermark(&mut store).unwrap(), ByDateTime(DateTime::MIN));
	assert!(store.state_get(from_ref(&seal_ledger_key())).unwrap().pop().flatten().is_none());
}

#[test]
fn a_wall_clock_first_admitted_is_the_operator_watermark_less_drop_and_the_gate_step_and_may_go_pre_epoch() {
	let step_past = |millis| ByDateTime(at_millis(millis).saturating_add(Duration::from_nanoseconds_const(1)));
	assert_eq!(ByDateTime::first_admitted(ByDateTime(at_millis(6_060_000)), ms(60_000)), step_past(5_999_999));
	assert_eq!(ByDateTime::first_admitted(ByDateTime(at_millis(1_000)), ms(60_000)), step_past(-59_001));
}

#[test]
fn the_wall_clock_domain_seals_on_the_wheel() {
	assert!(ByDateTime::arms_timer());
}

#[test]
fn the_wall_clock_domain_rejects_a_slots_size() {
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	assert!(ByDateTime::seal_span_of(&with).is_err());
}

#[test]
fn the_wall_clock_settings_carry_the_rolling_pane_and_none_for_a_tumbling_window() {
	let rolling = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(Duration::from_seconds(3600).unwrap()),
				lag: None,
				pane: Some(Duration::from_seconds(1).unwrap()),
				on_empty: OnEmpty::Remove,
			},
			Some(WithSpan::Duration(Duration::from_seconds(15).unwrap())),
		),
		drop: Some(WithSpan::Duration(Duration::from_seconds(20).unwrap())),
		forget: None,
	};
	let tumbling = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(Duration::from_seconds(60).unwrap()),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let rolling = ByDateTime::window_settings_of(&rolling).unwrap();
	let tumbling = ByDateTime::window_settings_of(&tumbling).unwrap();

	assert_eq!(rolling.size, Some(Duration::from_seconds(3600).unwrap()));
	assert_eq!(rolling.pane, Some(Duration::from_seconds(1).unwrap()));
	assert_eq!(rolling.drop, Duration::from_seconds(20).unwrap());
	assert_eq!(rolling.immutable, Some(Duration::from_seconds(15).unwrap()));
	assert_eq!(tumbling.pane, None);
	assert_eq!(tumbling.drop, Duration::zero());
	assert_eq!(tumbling.immutable, None);
}

#[test]
fn the_wall_clock_settings_refuse_a_missing_window_and_a_slots_size() {
	let count = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	assert!(ByDateTime::window_settings_of(&ApplyWith::default()).is_err());
	assert!(ByDateTime::window_settings_of(&count).is_err());
}

#[test]
fn the_wall_clock_settings_carry_the_slide_of_a_sliding_window() {
	let sliding = ApplyWith {
		windows: Windows::Single(
			WindowKind::Sliding {
				size: WindowSize::Duration(Duration::from_seconds(600).unwrap()),
				slide: WindowSize::Duration(Duration::from_seconds(300).unwrap()),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let settings = ByDateTime::window_settings_of(&sliding).unwrap();

	assert_eq!(settings.size, Some(Duration::from_seconds(600).unwrap()));
	assert_eq!(settings.slide, Some(Duration::from_seconds(300).unwrap()));
}

#[test]
fn the_wall_clock_settings_carry_the_gap_of_a_session_window() {
	let session = ApplyWith {
		windows: Windows::Single(
			WindowKind::Session {
				gap: Duration::from_seconds(30).unwrap(),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let settings = ByDateTime::window_settings_of(&session).unwrap();

	assert_eq!(settings.gap, Some(Duration::from_seconds(30).unwrap()));
	assert_eq!(settings.size, None, "a session has no fixed size");
	assert_eq!(settings.slide, None);
}
